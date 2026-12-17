package smtp

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// AttachmentMeta describes an email attachment without embedding its binary payload.
type AttachmentMeta struct {
	ID          string `json:"id"`
	Index       int    `json:"index"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int    `json:"size"`
	Inline      bool   `json:"inline"`
	ContentID   string `json:"content_id,omitempty"`
}

// AttachmentData holds attachment metadata along with its decoded raw bytes.
type AttachmentData struct {
	AttachmentMeta
	Data []byte
}

// ParsedMessage represents the structured view extracted from a raw RFC 5322 / MIME email.
type ParsedMessage struct {
	From        string              `json:"from"`
	To          []string            `json:"to"`
	Cc          []string            `json:"cc"`
	Subject     string              `json:"subject"`
	Date        time.Time           `json:"date"`
	MessageID   string              `json:"message_id"`
	Headers     map[string][]string `json:"headers"`
	TextBody    string              `json:"text_body"`
	HTMLBody    string              `json:"html_body"`
	Snippet     string              `json:"snippet"`
	Attachments []AttachmentMeta    `json:"attachments"`
	OTPCodes    []string            `json:"otp_codes"`
	OTPCode     string              `json:"otp_code,omitempty"`
}

const maxMIMEDepth = 16

var (
	htmlTagRe       = regexp.MustCompile(`<[^>]*>`)
	htmlStyleRe     = regexp.MustCompile(`(?is)<(style|script)[^>]*>.*?</(style|script)>`)
	whitespaceRe    = regexp.MustCompile(`\s+`)
	otpAfterKwRe    = regexp.MustCompile(`(?i)(?:verification\s*code|verify\s*code|security\s*code|passcode|one[- ]?time\s*(?:password|passcode|code)|login\s*code|auth(?:entication)?\s*code|confirmation\s*code|2fa\s*code|mfa\s*code|\botp\b|\bpin\s*code\b|验证码|校验码|动态码|安全码|登录码|确认码|口令)[^\d\r\n]{0,32}(?:^|[^\dA-Za-z])(\d{4,8})(?:$|[^\dA-Za-z])`)
	otpBeforeKwRe   = regexp.MustCompile(`(?i)(?:^|[^\dA-Za-z])(\d{4,8})(?:$|[^\dA-Za-z])[^\r\n]{0,24}(?:is\s+your\s+(?:verification|security|login|otp|confirmation|one[- ]?time|2fa|mfa)\s*code|为您的.{0,6}(?:验证码|校验码|动态码|安全码)|是您的.{0,6}(?:验证码|校验码|动态码|安全码))`)
	subjectCodeRe   = regexp.MustCompile(`(?i)(?:code|otp|验证码|校验码|动态码)[^\d]{0,12}(\d{4,8})\b`)
	latin1DecodeBuf = func(r io.Reader) io.Reader {
		return &latin1Reader{r: r}
	}
)

type latin1Reader struct {
	r   io.Reader
	buf []byte
}

func (l *latin1Reader) Read(p []byte) (int, error) {
	if len(l.buf) > 0 {
		n := copy(p, l.buf)
		l.buf = l.buf[n:]
		return n, nil
	}
	raw := make([]byte, max(1, len(p)/2))
	n, err := l.r.Read(raw)
	if n > 0 {
		out := make([]byte, 0, n*2)
		for _, b := range raw[:n] {
			out = utf8.AppendRune(out, rune(b))
		}
		copied := copy(p, out)
		if copied < len(out) {
			l.buf = out[copied:]
		}
		return copied, nil
	}
	return 0, err
}

func newWordDecoder() *mime.WordDecoder {
	return &mime.WordDecoder{
		CharsetReader: func(charset string, input io.Reader) (io.Reader, error) {
			cs := strings.ToLower(strings.TrimSpace(charset))
			switch cs {
			case "", "utf-8", "utf8", "us-ascii", "ascii":
				return input, nil
			case "iso-8859-1", "latin1", "latin-1", "windows-1252", "cp1252":
				return latin1DecodeBuf(input), nil
			default:
				// Best-effort passthrough so unusual charsets never fail message parsing.
				return input, nil
			}
		},
	}
}

func decodeHeaderValue(dec *mime.WordDecoder, val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return ""
	}
	decoded, err := dec.DecodeHeader(val)
	if err != nil {
		return val
	}
	return decoded
}

func parseAddressField(dec *mime.WordDecoder, raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	// Decode RFC 2047 words first if mail.ParseAddressList struggles or to normalize names.
	list, err := mail.ParseAddressList(raw)
	if err == nil && len(list) > 0 {
		out := make([]string, 0, len(list))
		for _, addr := range list {
			name := decodeHeaderValue(dec, addr.Name)
			if name != "" {
				out = append(out, fmt.Sprintf("%s <%s>", name, addr.Address))
			} else {
				out = append(out, addr.Address)
			}
		}
		return out
	}
	decoded := decodeHeaderValue(dec, raw)
	if decoded == "" {
		return nil
	}
	parts := strings.Split(decoded, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ParseMIME parses raw RFC 5322 email bytes into structured headers, text/HTML bodies,
// attachments metadata, and extracted OTP codes. If includeAttachmentData is true,
// decoded attachment payloads are also returned.
func ParseMIME(raw []byte, receivedAt time.Time, includeAttachmentData bool) (ParsedMessage, []AttachmentData) {
	dec := newWordDecoder()
	parsed := ParsedMessage{
		Date:        receivedAt,
		Headers:     make(map[string][]string),
		Attachments: []AttachmentMeta{},
		OTPCodes:    []string{},
	}
	var attData []AttachmentData

	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		// Graceful fallback for malformed raw messages so caught mail is never dropped.
		parsed.TextBody = strings.TrimSpace(string(raw))
		parsed.Snippet = buildSnippet(parsed.TextBody, "")
		parsed.OTPCodes = extractOTPCodes("", parsed.TextBody, "")
		if len(parsed.OTPCodes) > 0 {
			parsed.OTPCode = parsed.OTPCodes[0]
		}
		return parsed, nil
	}

	for k, vals := range msg.Header {
		cp := make([]string, len(vals))
		copy(cp, vals)
		parsed.Headers[k] = cp
	}

	parsed.Subject = decodeHeaderValue(dec, msg.Header.Get("Subject"))
	parsed.MessageID = strings.TrimSpace(msg.Header.Get("Message-ID"))
	if d, derr := msg.Header.Date(); derr == nil && !d.IsZero() {
		parsed.Date = d
	}

	if fromList := parseAddressField(dec, msg.Header.Get("From")); len(fromList) > 0 {
		parsed.From = fromList[0]
	}
	parsed.To = parseAddressField(dec, msg.Header.Get("To"))
	parsed.Cc = parseAddressField(dec, msg.Header.Get("Cc"))

	var textParts []string
	var htmlParts []string
	var attIndex int

	var walk func(ctHeader, cteHeader, cdHeader, cidHeader string, r io.Reader, depth int)
	walk = func(ctHeader, cteHeader, cdHeader, cidHeader string, r io.Reader, depth int) {
		if depth > maxMIMEDepth {
			return
		}
		mediaType := "text/plain"
		var params map[string]string
		if strings.TrimSpace(ctHeader) != "" {
			if mt, p, perr := mime.ParseMediaType(ctHeader); perr == nil {
				mediaType = strings.ToLower(mt)
				params = p
			}
		}

		if strings.HasPrefix(mediaType, "multipart/") {
			boundary := params["boundary"]
			if boundary == "" {
				return
			}
			mr := multipart.NewReader(r, boundary)
			for {
				part, perr := mr.NextPart()
				if perr != nil {
					break
				}
				walk(
					part.Header.Get("Content-Type"),
					part.Header.Get("Content-Transfer-Encoding"),
					part.Header.Get("Content-Disposition"),
					part.Header.Get("Content-ID"),
					part,
					depth+1,
				)
				_ = part.Close()
			}
			return
		}

		bodyBytes, _ := decodePartBody(cteHeader, r)

		var disp string
		var dispParams map[string]string
		if strings.TrimSpace(cdHeader) != "" {
			if d, dp, derr := mime.ParseMediaType(cdHeader); derr == nil {
				disp = strings.ToLower(d)
				dispParams = dp
			}
		}

		filename := ""
		if dispParams != nil && dispParams["filename"] != "" {
			filename = decodeHeaderValue(dec, dispParams["filename"])
		} else if params != nil && params["name"] != "" {
			filename = decodeHeaderValue(dec, params["name"])
		}

		contentID := strings.Trim(strings.TrimSpace(cidHeader), "<>")
		isAttachment := disp == "attachment" ||
			filename != "" ||
			(disp == "inline" && contentID != "" && mediaType != "text/plain" && mediaType != "text/html") ||
			(!strings.HasPrefix(mediaType, "text/") && mediaType != "")

		if isAttachment {
			if filename == "" {
				ext := ".bin"
				if exts, _ := mime.ExtensionsByType(mediaType); len(exts) > 0 {
					ext = exts[0]
				}
				filename = fmt.Sprintf("attachment-%d%s", attIndex+1, ext)
			}
			meta := AttachmentMeta{
				ID:          fmt.Sprintf("att-%d", attIndex),
				Index:       attIndex,
				Filename:    filename,
				ContentType: mediaType,
				Size:        len(bodyBytes),
				Inline:      disp == "inline" || contentID != "",
				ContentID:   contentID,
			}
			attIndex++
			parsed.Attachments = append(parsed.Attachments, meta)
			if includeAttachmentData {
				attData = append(attData, AttachmentData{
					AttachmentMeta: meta,
					Data:           bodyBytes,
				})
			}
			return
		}

		switch mediaType {
		case "text/html":
			htmlParts = append(htmlParts, string(bodyBytes))
		default:
			textParts = append(textParts, string(bodyBytes))
		}
	}

	walk(
		msg.Header.Get("Content-Type"),
		msg.Header.Get("Content-Transfer-Encoding"),
		msg.Header.Get("Content-Disposition"),
		msg.Header.Get("Content-ID"),
		msg.Body,
		0,
	)

	parsed.TextBody = strings.TrimSpace(strings.Join(textParts, "\n"))
	parsed.HTMLBody = strings.TrimSpace(strings.Join(htmlParts, "\n"))
	parsed.Snippet = buildSnippet(parsed.TextBody, parsed.HTMLBody)
	parsed.OTPCodes = extractOTPCodes(parsed.Subject, parsed.TextBody, parsed.HTMLBody)
	if len(parsed.OTPCodes) > 0 {
		parsed.OTPCode = parsed.OTPCodes[0]
	}

	return parsed, attData
}

func decodePartBody(cte string, r io.Reader) ([]byte, error) {
	enc := strings.ToLower(strings.TrimSpace(cte))
	switch enc {
	case "base64":
		raw, err := io.ReadAll(r)
		if err != nil {
			return raw, err
		}
		cleaned := stripWhitespaceBytes(raw)
		if len(cleaned) == 0 {
			return nil, nil
		}
		out, err := base64.StdEncoding.DecodeString(string(cleaned))
		if err != nil {
			if out2, err2 := base64.RawStdEncoding.DecodeString(strings.TrimRight(string(cleaned), "=")); err2 == nil {
				return out2, nil
			}
			return raw, err
		}
		return out, nil
	case "quoted-printable":
		return io.ReadAll(quotedprintable.NewReader(r))
	default:
		return io.ReadAll(r)
	}
}

func stripWhitespaceBytes(in []byte) []byte {
	out := make([]byte, 0, len(in))
	for _, b := range in {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			out = append(out, b)
		}
	}
	return out
}

func stripHTML(html string) string {
	if html == "" {
		return ""
	}
	s := htmlStyleRe.ReplaceAllString(html, " ")
	s = htmlTagRe.ReplaceAllString(s, " ")
	s = strings.ReplaceAll(s, "&nbsp;", " ")
	s = strings.ReplaceAll(s, "&amp;", "&")
	s = strings.ReplaceAll(s, "&lt;", "<")
	s = strings.ReplaceAll(s, "&gt;", ">")
	s = strings.ReplaceAll(s, "&quot;", `"`)
	s = strings.ReplaceAll(s, "&#39;", "'")
	return strings.TrimSpace(whitespaceRe.ReplaceAllString(s, " "))
}

func buildSnippet(textBody, htmlBody string) string {
	src := strings.TrimSpace(textBody)
	if src == "" {
		src = stripHTML(htmlBody)
	}
	src = strings.TrimSpace(whitespaceRe.ReplaceAllString(src, " "))
	const maxRunes = 160
	runes := []rune(src)
	if len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "..."
	}
	return src
}

func extractOTPCodes(subject, textBody, htmlBody string) []string {
	seen := make(map[string]struct{})
	var codes []string
	add := func(code string) {
		if len(code) < 4 || len(code) > 8 {
			return
		}
		if _, ok := seen[code]; ok {
			return
		}
		seen[code] = struct{}{}
		codes = append(codes, code)
	}

	if subject != "" {
		for _, m := range subjectCodeRe.FindAllStringSubmatch(subject, -1) {
			if len(m) > 1 {
				add(m[1])
			}
		}
	}

	sources := []string{subject, textBody}
	if stripped := stripHTML(htmlBody); stripped != "" {
		sources = append(sources, stripped)
	}

	for _, src := range sources {
		if src == "" {
			continue
		}
		for _, m := range otpAfterKwRe.FindAllStringSubmatch(src, -1) {
			if len(m) > 1 {
				add(m[1])
			}
		}
		for _, m := range otpBeforeKwRe.FindAllStringSubmatch(src, -1) {
			if len(m) > 1 {
				add(m[1])
			}
		}
	}

	if codes == nil {
		return []string{}
	}
	return codes
}

// ComposeOptions specifies inputs for building an RFC 5322 / MIME email.
type ComposeOptions struct {
	From        string
	To          []string
	Cc          []string
	Subject     string
	TextBody    string
	HTMLBody    string
	MessageID   string
	Date        time.Time
	Attachments []ComposeAttachment
}

// ComposeAttachment describes an attachment to embed when composing a MIME email.
type ComposeAttachment struct {
	Filename    string
	ContentType string
	Data        []byte
	Inline      bool
	ContentID   string
}

// BuildEML constructs a standards-compliant RFC 5322 / MIME message.
func BuildEML(opt ComposeOptions) []byte {
	var buf bytes.Buffer
	date := opt.Date
	if date.IsZero() {
		date = time.Now().UTC()
	}
	msgID := opt.MessageID
	if msgID == "" {
		msgID = fmt.Sprintf("<%d@midbox.local>", time.Now().UnixNano())
	}

	from := strings.TrimSpace(opt.From)
	if from == "" {
		from = "noreply@midbox.local"
	}
	from = encodeAddressHeader(from)
	subject := opt.Subject
	if !isASCII(subject) {
		subject = mime.BEncoding.Encode("utf-8", subject)
	}

	fmt.Fprintf(&buf, "From: %s\r\n", from)
	if len(opt.To) > 0 {
		fmt.Fprintf(&buf, "To: %s\r\n", encodeAddressListHeader(opt.To))
	}
	if len(opt.Cc) > 0 {
		fmt.Fprintf(&buf, "Cc: %s\r\n", encodeAddressListHeader(opt.Cc))
	}
	fmt.Fprintf(&buf, "Subject: %s\r\n", subject)
	fmt.Fprintf(&buf, "Date: %s\r\n", date.Format(time.RFC1123Z))
	fmt.Fprintf(&buf, "Message-ID: %s\r\n", msgID)
	fmt.Fprintf(&buf, "MIME-Version: 1.0\r\n")

	hasText := strings.TrimSpace(opt.TextBody) != ""
	hasHTML := strings.TrimSpace(opt.HTMLBody) != ""
	hasAtts := len(opt.Attachments) > 0

	if !hasAtts && hasText && !hasHTML {
		buf.WriteString("Content-Type: text/plain; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(opt.TextBody))
		return buf.Bytes()
	}
	if !hasAtts && hasHTML && !hasText {
		buf.WriteString("Content-Type: text/html; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(opt.HTMLBody))
		return buf.Bytes()
	}
	if !hasAtts && !hasText && !hasHTML {
		buf.WriteString("Content-Type: text/plain; charset=utf-8\r\n\r\n")
		return buf.Bytes()
	}

	if !hasAtts {
		altBoundary := fmt.Sprintf("midbox-alt-%d", time.Now().UnixNano())
		fmt.Fprintf(&buf, "Content-Type: multipart/alternative; boundary=%q\r\n\r\n", altBoundary)
		writeAlternativeParts(&buf, altBoundary, opt.TextBody, opt.HTMLBody)
		fmt.Fprintf(&buf, "--%s--\r\n", altBoundary)
		return buf.Bytes()
	}

	mixBoundary := fmt.Sprintf("midbox-mix-%d", time.Now().UnixNano())
	fmt.Fprintf(&buf, "Content-Type: multipart/mixed; boundary=%q\r\n\r\n", mixBoundary)

	if hasText && hasHTML {
		altBoundary := fmt.Sprintf("midbox-alt-%d", time.Now().UnixNano()+1)
		fmt.Fprintf(&buf, "--%s\r\n", mixBoundary)
		fmt.Fprintf(&buf, "Content-Type: multipart/alternative; boundary=%q\r\n\r\n", altBoundary)
		writeAlternativeParts(&buf, altBoundary, opt.TextBody, opt.HTMLBody)
		fmt.Fprintf(&buf, "--%s--\r\n", altBoundary)
	} else if hasHTML {
		fmt.Fprintf(&buf, "--%s\r\n", mixBoundary)
		buf.WriteString("Content-Type: text/html; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(opt.HTMLBody))
		buf.WriteString("\r\n")
	} else if hasText {
		fmt.Fprintf(&buf, "--%s\r\n", mixBoundary)
		buf.WriteString("Content-Type: text/plain; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(opt.TextBody))
		buf.WriteString("\r\n")
	}

	for _, att := range opt.Attachments {
		ct := att.ContentType
		if ct == "" {
			ct = "application/octet-stream"
		}
		disp := "attachment"
		if att.Inline {
			disp = "inline"
		}
		fname := att.Filename
		if fname == "" {
			fname = "attachment.bin"
		}
		fmt.Fprintf(&buf, "--%s\r\n", mixBoundary)
		fmt.Fprintf(&buf, "Content-Type: %s; name=%q\r\n", ct, fname)
		fmt.Fprintf(&buf, "Content-Disposition: %s; filename=%q\r\n", disp, fname)
		if att.ContentID != "" {
			fmt.Fprintf(&buf, "Content-ID: <%s>\r\n", strings.Trim(att.ContentID, "<>"))
		}
		buf.WriteString("Content-Transfer-Encoding: base64\r\n\r\n")
		encoded := base64.StdEncoding.EncodeToString(att.Data)
		for i := 0; i < len(encoded); i += 76 {
			end := min(i+76, len(encoded))
			buf.WriteString(encoded[i:end])
			buf.WriteString("\r\n")
		}
	}

	fmt.Fprintf(&buf, "--%s--\r\n", mixBoundary)
	return buf.Bytes()
}

func writeAlternativeParts(buf *bytes.Buffer, boundary, textBody, htmlBody string) {
	if strings.TrimSpace(textBody) != "" {
		fmt.Fprintf(buf, "--%s\r\n", boundary)
		buf.WriteString("Content-Type: text/plain; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(textBody))
		buf.WriteString("\r\n")
	}
	if strings.TrimSpace(htmlBody) != "" {
		fmt.Fprintf(buf, "--%s\r\n", boundary)
		buf.WriteString("Content-Type: text/html; charset=utf-8\r\n")
		buf.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(normalizeCRLF(htmlBody))
		buf.WriteString("\r\n")
	}
}

func encodeAddressHeader(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || isASCII(raw) {
		return raw
	}
	if addr, err := mail.ParseAddress(raw); err == nil {
		return addr.String()
	}
	return raw
}

func encodeAddressListHeader(list []string) string {
	out := make([]string, 0, len(list))
	for _, item := range list {
		out = append(out, encodeAddressHeader(item))
	}
	return strings.Join(out, ", ")
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func normalizeCRLF(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return strings.ReplaceAll(s, "\n", "\r\n")
}
