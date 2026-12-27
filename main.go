package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

const (
	endpoint     = "wss://uniproxy.alice.yandex.net/uni.ws"
	defaultVoice = "shitova.us"
	rate         = 24000
	pcmFormat    = "audio/x-pcm;bit=16;rate=24000"
	chunkChars   = 700
	maxTextChars = 8000
	maxFrame     = 4 << 20
	maxPCMBytes  = 24000 * 2 * 600
	connectWait  = 10 * time.Second
	chunkWait    = 25 * time.Second
)

type Voice struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Note string `json:"note,omitempty"`
}

// VOICES повторяет список, проверенный в PR #139 (TTS.Generate).
var voices = []Voice{
	{ID: "shitova.us", Name: "Алиса", Note: "женский, голос штатной Алисы"},
	{ID: "zahar", Name: "Захар", Note: "мужской"},
	{ID: "ermil", Name: "Ермил", Note: "мужской, низкий"},
	{ID: "kolya", Name: "Коля", Note: "мужской"},
	{ID: "kostya", Name: "Костя", Note: "мужской"},
	{ID: "valtz", Name: "Вальц", Note: "мужской, низкий"},
	{ID: "oksana", Name: "Оксана", Note: "женский"},
	{ID: "jane", Name: "Джейн", Note: "женский"},
	{ID: "omazh", Name: "Омаж", Note: "женский"},
	{ID: "alyss", Name: "Алисс", Note: "женский"},
	{ID: "nastya", Name: "Настя", Note: "женский"},
	{ID: "sasha", Name: "Саша", Note: "женский"},
	{ID: "good_oksana", Name: "Оксана (мягкая)", Note: "женский"},
}

func main() {
	if len(os.Args) > 1 {
		runCLI()
		return
	}
	if err := serve(); err != nil {
		fmt.Fprintln(os.Stderr, "station-voice:", err)
		os.Exit(1)
	}
}

func runCLI() {
	fs := flag.NewFlagSet("station-voice", flag.ExitOnError)
	text := fs.String("tts", "", "текст для озвучки")
	voice := fs.String("voice", defaultVoice, "id голоса")
	lang := fs.String("lang", "ru", "язык")
	speed := fs.Float64("speed", 1.0, "скорость 0.5..2.0")
	out := fs.String("out", "station-voice.wav", "куда сохранить WAV")
	_ = fs.Parse(os.Args[1:])
	if strings.TrimSpace(*text) == "" {
		fmt.Fprintln(os.Stderr, "укажите -tts «текст»")
		os.Exit(2)
	}
	pcm, err := synthesize(*text, *voice, *lang, *speed)
	if err != nil {
		fmt.Fprintln(os.Stderr, "station-voice:", err)
		os.Exit(1)
	}
	if err := writeWAV(*out, pcm); err != nil {
		fmt.Fprintln(os.Stderr, "station-voice:", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "OK: %s (%d байт PCM, %d Гц)\n", *out, len(pcm), rate)
}

// ---------- stdio RPC (протокол плагинов YaJarvis, api 1) ----------

type rpcCall struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func readFrame(r *bufio.Reader) (rpcCall, error) {
	var call rpcCall
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return call, err
	}
	n := binary.LittleEndian.Uint32(h[:])
	if n == 0 || n > maxFrame {
		return call, errors.New("некорректная длина кадра плагина")
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return call, err
	}
	if err := json.Unmarshal(data, &call); err != nil {
		return call, fmt.Errorf("некорректный JSON плагина: %w", err)
	}
	return call, nil
}

func writeFrame(w *bufio.Writer, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(data) == 0 || len(data) > maxFrame {
		return errors.New("ответ плагина слишком большой")
	}
	var h [4]byte
	binary.LittleEndian.PutUint32(h[:], uint32(len(data)))
	if _, err := w.Write(h[:]); err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	return w.Flush()
}

func serve() error {
	in := bufio.NewReader(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	first, err := readFrame(in)
	if err != nil {
		return err
	}
	if first.Method != "init" {
		return errors.New("ожидался кадр init")
	}
	var initParams struct {
		API int `json:"api"`
	}
	if err := json.Unmarshal(first.Params, &initParams); err != nil || initParams.API != 1 {
		return errors.New("неподдерживаемый протокол плагина")
	}
	if err := writeFrame(out, map[string]any{"result": map[string]any{"api": 1, "tools": []any{}}}); err != nil {
		return err
	}
	for {
		call, err := readFrame(in)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		switch call.Method {
		case "shutdown":
			return nil
		case "configure":
			if err := writeFrame(out, map[string]any{"result": nil}); err != nil {
				return err
			}
		case "tts.voices":
			if err := writeFrame(out, map[string]any{"result": voices}); err != nil {
				return err
			}
		case "tts.speak":
			var req struct {
				Text     string  `json:"text"`
				Voice    string  `json:"voice"`
				Language string  `json:"language"`
				Speed    float64 `json:"speed"`
			}
			if err := json.Unmarshal(call.Params, &req); err != nil {
				if verr := writeFrame(out, map[string]any{"error": "Некорректный запрос озвучки"}); verr != nil {
					return verr
				}
				continue
			}
			if strings.TrimSpace(req.Language) == "" {
				req.Language = "ru"
			}
			pcm, err := synthesize(req.Text, req.Voice, req.Language, req.Speed)
			if err != nil {
				if verr := writeFrame(out, map[string]any{"error": err.Error()}); verr != nil {
					return verr
				}
				continue
			}
			result := map[string]any{
				"audio": base64.StdEncoding.EncodeToString(pcm),
				"rate":  rate,
			}
			if err := writeFrame(out, map[string]any{"result": result}); err != nil {
				return err
			}
		default:
			if err := writeFrame(out, map[string]any{"result": nil}); err != nil {
				return err
			}
		}
	}
}

// ---------- TTS via uniproxy ----------

type noteKind int

const (
	noteOther noteKind = iota
	noteSpeak
	noteEnd
	noteError
)

type note struct {
	kind   noteKind
	stream uint32
	err    string
}

func parseNote(text, messageID string) note {
	var v map[string]any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		return note{kind: noteOther}
	}
	if sc, ok := v["streamcontrol"].(map[string]any); ok {
		action, _ := asUint(sc["action"])
		if action == 0 {
			if sid, ok := asUint(sc["streamId"]); ok {
				return note{kind: noteEnd, stream: sid}
			}
		}
		return note{kind: noteOther}
	}
	d, ok := v["directive"].(map[string]any)
	if !ok {
		return note{kind: noteOther}
	}
	header, _ := d["header"].(map[string]any)
	name, _ := header["name"].(string)
	switch name {
	case "Speak":
		ref, _ := header["refMessageId"].(string)
		if ref != messageID {
			return note{kind: noteOther}
		}
		if sid, ok := asUint(header["streamId"]); ok {
			return note{kind: noteSpeak, stream: sid}
		}
	case "EventException", "Error":
		msg := "ошибка синтеза"
		if payload, ok := d["payload"].(map[string]any); ok {
			if e, ok := payload["error"].(map[string]any); ok {
				if m, ok := e["message"].(string); ok && m != "" {
					msg = m
				}
			}
		}
		return note{kind: noteError, err: msg}
	}
	return note{kind: noteOther}
}

func asUint(v any) (uint32, bool) {
	switch x := v.(type) {
	case float64:
		if x < 0 || x > 4294967295 || math.Trunc(x) != x {
			return 0, false
		}
		return uint32(x), true
	case json.Number:
		n, err := strconv.ParseUint(x.String(), 10, 32)
		if err != nil {
			return 0, false
		}
		return uint32(n), true
	case string:
		n, err := strconv.ParseUint(x, 10, 32)
		if err != nil {
			return 0, false
		}
		return uint32(n), true
	}
	return 0, false
}

func validVoice(v string) bool {
	if len(v) < 1 || len(v) > 48 {
		return false
	}
	for i := 0; i < len(v); i++ {
		b := v[i]
		if (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '.' || b == '_' || b == '-' {
			continue
		}
		return false
	}
	return true
}

func voiceExists(v string) bool {
	for _, item := range voices {
		if item.ID == v {
			return true
		}
	}
	return false
}

func langTag(language string) string {
	primary := strings.ToLower(strings.TrimSpace(language))
	if i := strings.IndexAny(primary, "-_"); i >= 0 {
		primary = primary[:i]
	}
	switch primary {
	case "en":
		return "en-US"
	case "tr":
		return "tr-TR"
	case "uk":
		return "uk-UA"
	case "kk":
		return "kk-KZ"
	default:
		return "ru-RU"
	}
}

func messageID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	h := hex.EncodeToString(b)
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[0:8], h[8:12], h[12:16], h[16:20], h[20:32])
}

func generateEvent(messageID, text, voice, lang string, speed float64) string {
	event := map[string]any{
		"event": map[string]any{
			"header": map[string]any{
				"namespace": "TTS",
				"name":      "Generate",
				"messageId": messageID,
			},
			"payload": map[string]any{
				"text":   text,
				"voice":  voice,
				"lang":   lang,
				"format": pcmFormat,
				"speed":  speed,
			},
		},
	}
	data, _ := json.Marshal(event)
	return string(data)
}

func splitText(text string, max int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	var sentences []string
	var b strings.Builder
	for _, r := range text {
		b.WriteRune(r)
		if r == '.' || r == '!' || r == '?' || r == '…' || r == '\n' {
			sentences = append(sentences, b.String())
			b.Reset()
		}
	}
	if strings.TrimSpace(b.String()) != "" {
		sentences = append(sentences, b.String())
	}
	var out []string
	var cur string
	flush := func() {
		if t := strings.TrimSpace(cur); t != "" {
			out = append(out, t)
		}
		cur = ""
	}
	for _, s := range sentences {
		if utf8.RuneCountInString(s) > max {
			flush()
			out = append(out, splitLong(s, max)...)
		} else if utf8.RuneCountInString(cur)+utf8.RuneCountInString(s) > max {
			flush()
			cur = s
		} else {
			cur += s
		}
	}
	flush()
	return out
}

func splitLong(s string, max int) []string {
	var out []string
	r := []rune(strings.TrimSpace(s))
	for len(r) > max {
		cut := max
		for i := max - 1; i > max/2; i-- {
			if r[i] == ' ' || r[i] == ',' || r[i] == ';' {
				cut = i + 1
				break
			}
		}
		out = append(out, strings.TrimSpace(string(r[:cut])))
		r = r[cut:]
		for len(r) > 0 && (r[0] == ' ' || r[0] == ',' || r[0] == ';') {
			r = r[1:]
		}
	}
	if t := strings.TrimSpace(string(r)); t != "" {
		out = append(out, t)
	}
	return out
}

func connectWS() (*websocket.Conn, error) {
	dialer := &websocket.Dialer{
		HandshakeTimeout: connectWait,
		Proxy:            http.ProxyFromEnvironment,
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{Timeout: connectWait, KeepAlive: 30 * time.Second}).DialContext(ctx, network, addr)
		},
	}
	header := http.Header{}
	header.Set("User-Agent", "YaJarvis")
	conn, resp, err := dialer.Dial(endpoint, header)
	if err != nil {
		if resp != nil {
			if resp.Body != nil {
				resp.Body.Close()
			}
			return nil, fmt.Errorf("Синтез Яндекса недоступен (HTTP %d): %v", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("Нет связи с синтезом Яндекса: %v", err)
	}
	conn.SetReadLimit(maxFrame)
	return conn, nil
}

func synthesizeChunk(conn *websocket.Conn, id, text, voice, lang string, speed float64) ([]byte, error) {
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := conn.WriteMessage(websocket.TextMessage, []byte(generateEvent(id, text, voice, lang, speed))); err != nil {
		return nil, fmt.Errorf("Обрыв соединения с синтезом Яндекса: %v", err)
	}
	var stream uint32
	var haveStream bool
	var pcm []byte
	for {
		_ = conn.SetReadDeadline(time.Now().Add(chunkWait))
		mt, data, err := conn.ReadMessage()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				return nil, errors.New("Синтез Яндекса не ответил вовремя")
			}
			return nil, fmt.Errorf("Синтез Яндекса закрыл соединение: %v", err)
		}
		switch mt {
		case websocket.TextMessage:
			n := parseNote(string(data), id)
			switch n.kind {
			case noteSpeak:
				stream = n.stream
				haveStream = true
			case noteEnd:
				if haveStream && n.stream == stream {
					return pcm, nil
				}
			case noteError:
				if strings.Contains(n.err, "Unsupported voice") {
					return nil, fmt.Errorf("Яндекс не знает голос «%s»", voice)
				}
				msg := n.err
				if r := []rune(msg); len(r) > 200 {
					msg = string(r[:200])
				}
				return nil, fmt.Errorf("Синтез Яндекса отклонил запрос: %s", msg)
			}
		case websocket.BinaryMessage:
			if len(data) >= 4 {
				sid := binary.BigEndian.Uint32(data[:4])
				if haveStream && sid == stream {
					pcm = append(pcm, data[4:]...)
					if len(pcm) > maxPCMBytes {
						return nil, errors.New("Синтез Яндекса вернул слишком длинную речь")
					}
				}
			}
		case websocket.CloseMessage:
			return nil, errors.New("Синтез Яндекса закрыл соединение")
		}
	}
}

func synthesize(text, voice, language string, speed float64) ([]byte, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, errors.New("Нечего озвучивать")
	}
	voice = strings.TrimSpace(voice)
	if voice == "" {
		voice = defaultVoice
	}
	if !validVoice(voice) {
		return nil, errors.New("Некорректное имя голоса")
	}
	if !voiceExists(voice) {
		return nil, fmt.Errorf("Яндекс не знает голос «%s»", voice)
	}
	if math.IsNaN(speed) || math.IsInf(speed, 0) || speed == 0 {
		speed = 1.0
	}
	if speed < 0.5 {
		speed = 0.5
	}
	if speed > 2 {
		speed = 2
	}
	if utf8.RuneCountInString(text) > maxTextChars {
		text = string([]rune(text)[:maxTextChars])
	}
	lang := langTag(language)
	parts := splitText(text, chunkChars)
	if len(parts) == 0 {
		return nil, errors.New("Нечего озвучивать")
	}
	conn, err := connectWS()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var pcm []byte
	for _, part := range parts {
		partPCM, err := synthesizeChunk(conn, messageID(), part, voice, lang, speed)
		if err != nil {
			return nil, err
		}
		pcm = append(pcm, partPCM...)
	}
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	if len(pcm) < 2 {
		return nil, errors.New("Синтез Яндекса вернул пустой звук")
	}
	pcm = pcm[:len(pcm)&^1]
	return pcm, nil
}

func writeWAV(path string, pcm []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := make([]byte, 44)
	copy(h[0:4], "RIFF")
	binary.LittleEndian.PutUint32(h[4:8], uint32(36+len(pcm)))
	copy(h[8:12], "WAVE")
	copy(h[12:16], "fmt ")
	binary.LittleEndian.PutUint32(h[16:20], 16)
	binary.LittleEndian.PutUint16(h[20:22], 1)
	binary.LittleEndian.PutUint16(h[22:24], 1)
	binary.LittleEndian.PutUint32(h[24:28], rate)
	binary.LittleEndian.PutUint32(h[28:32], rate*2)
	binary.LittleEndian.PutUint16(h[32:34], 2)
	binary.LittleEndian.PutUint16(h[34:36], 16)
	copy(h[36:40], "data")
	binary.LittleEndian.PutUint32(h[40:44], uint32(len(pcm)))
	if _, err := f.Write(h); err != nil {
		return err
	}
	_, err = f.Write(pcm)
	return err
}
