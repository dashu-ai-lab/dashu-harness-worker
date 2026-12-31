package worker

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strings"
	"syscall"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 协调接口只接受现有的私有 Worker 受众值。每次请求单独读取令牌，
// 令牌不会随任务回执持久化。
type Coordination interface {
	Pull(context.Context, string) (Pull, error)
	Read(context.Context, Claim) (Claim, error)
	Renew(context.Context, string, Claim) (Renewal, error)
	Event(context.Context, string, Claim, Event) (Task, error)
	Complete(context.Context, string, Claim, Result) (Task, error)
}
type RemoteFault struct{ HTTP, Code int }

func (e RemoteFault) Error() string {
	return fmt.Sprintf("coordination returned HTTP %d code %d", e.HTTP, e.Code)
}
func (e RemoteFault) Retryable() bool { return e.HTTP == 429 || e.HTTP >= 500 }
func retryable(e error) bool {
	var f RemoteFault
	if errors.As(e, &f) {
		return f.Retryable()
	}
	return errors.Is(e, ErrUnavailable)
}

type CredentialSource interface {
	Bearer(context.Context) (string, error)
}
type TokenFile string

func (f TokenFile) Bearer(ctx context.Context) (string, error) {
	if ctx.Err() != nil {
		return "", ErrUnavailable
	}
	file, e := os.OpenFile(string(f), os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if e != nil {
		return "", ErrUnavailable
	}
	defer file.Close()
	st, e := file.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return "", ErrUnavailable
	}
	b, e := io.ReadAll(io.LimitReader(file, 8193))
	if e != nil || len(b) > 8192 {
		return "", ErrUnavailable
	}
	v := strings.TrimSpace(string(b))
	if !validToken(v) {
		return "", ErrUnavailable
	}
	return v, nil
}

var bearerPattern = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

func validToken(x string) bool {
	return len(x) <= 8192 && bearerPattern.MatchString(x)
}

type Client struct {
	origin string
	http   *http.Client
	creds  CredentialSource
}

// 仅允许显式配置的 HTTPS 源站、CA 和客户端证书。
// 不使用代理、重定向、默认供应方端点或桌面认证兜底。
func NewClient(origin string, ca []byte, cert tls.Certificate, creds CredentialSource) (*Client, error) {
	if creds == nil {
		return nil, ErrInvalid
	}
	return newClient(origin, ca, cert, creds)
}

// 受管执行读回按请求注入短期凭据，不设置默认凭据。
func newClient(origin string, ca []byte, cert tls.Certificate, creds CredentialSource) (*Client, error) {
	u, e := url.Parse(origin)
	if e != nil || u.Scheme != "https" || u.Hostname() == "" || origin != "https://"+u.Host ||
		u.User != nil || len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		return nil, ErrInvalid
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, ErrInvalid
	}
	// 单次网络请求固定取冻结档的 3 秒预算，握手与响应头不得突破该预算。
	// 更短的上游期限仍由调用方 context 决定，本地不延长权威窗口。
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{cert}}, TLSHandshakeTimeout: RequestBudget, ResponseHeaderTimeout: RequestBudget}
	return &Client{origin, &http.Client{Transport: transport, Timeout: RequestBudget, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, creds}, nil
}

// 严格解析 JSON：协议字段必须精确匹配标签，而非只检查小写。
// Unicode 简单折叠可能使不同字面键覆盖同一个结构体字段。
// 动态模板变量和待二次解码的 RawMessage 不折叠键，但仍检查重复与深度。
func scan(d *json.Decoder, depth int, typ reflect.Type) error {
	if depth > 24 {
		return ErrInvalid
	}
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	v, e := d.Token()
	if e != nil {
		return ErrInvalid
	}
	switch v {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			s, ok := k.(string)
			if e != nil || !ok || seen[s] {
				return ErrInvalid
			}
			child, allowed := protocolField(typ, s)
			if !allowed {
				return ErrInvalid
			}
			seen[s] = true
			if e = scan(d, depth+1, child); e != nil {
				return e
			}
		}
	case json.Delim('['):
		var child reflect.Type
		if typ != nil && (typ.Kind() == reflect.Array || typ.Kind() == reflect.Slice) {
			child = typ.Elem()
		}
		for d.More() {
			if e = scan(d, depth+1, child); e != nil {
				return e
			}
		}
	default:
		return nil
	}
	if _, e = d.Token(); e != nil {
		return ErrInvalid
	}
	return nil
}

// 协议结构体按显式 JSON 标签匹配；匿名嵌入字段也参与匹配。
// map 的值继续按声明类型扫描，键本身保持区分大小写。
func protocolField(typ reflect.Type, name string) (reflect.Type, bool) {
	if typ == nil {
		return nil, true
	}
	if typ.Kind() == reflect.Map {
		return typ.Elem(), true
	}
	if typ.Kind() != reflect.Struct {
		return nil, true
	}
	for _, f := range reflect.VisibleFields(typ) {
		if !f.IsExported() || f.Tag.Get("json") == "-" {
			continue
		}
		key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if key == "" {
			if f.Anonymous {
				continue // VisibleFields 已包含匿名嵌入的实际协议字段。
			}
			key = f.Name
		}
		if key == name {
			return f.Type, true
		}
	}
	return nil, false
}

func strict(raw []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if scan(d, 0, reflect.TypeOf(out)) != nil {
		return ErrInvalid
	}
	if _, e := d.Token(); e != io.EOF {
		return ErrInvalid
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if e := d.Decode(out); e != nil {
		return ErrInvalid
	}
	return nil
}
func (c *Client) call(ctx context.Context, method, path, k string, body, out any) error {
	if c.creds == nil {
		return ErrUnavailable
	}
	if k != "" && !keyPattern.MatchString(k) {
		return ErrInvalid
	}
	var data []byte
	var e error
	if body != nil {
		data, e = json.Marshal(body)
		if e != nil {
			return withCause(ErrInvalid, e)
		}
	}
	req, e := http.NewRequestWithContext(ctx, method, c.origin+path, bytes.NewReader(data))
	if e != nil {
		return withCause(ErrInvalid, e)
	}
	token, e := c.creds.Bearer(ctx)
	if e != nil {
		return withCause(ErrUnavailable, e)
	}
	if !validToken(token) {
		return ErrUnavailable
	}
	// 重试时请求关联标识必须更新，但 Idempotency-Key 仍是原键。
	rid, e := requestID()
	if e != nil {
		return withCause(ErrUnavailable, e)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Request-ID", rid)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method == http.MethodPost {
		if k == "" {
			return ErrInvalid
		}
		req.Header.Set("Idempotency-Key", k)
		// 重放策略由执行器负责。不能仅因为 POST 带有幂等键，
		// 就让传输层使用旧的 X-Request-ID 重放已发送的请求。
		req.GetBody = nil
	}
	res, e := c.http.Do(req)
	if e != nil {
		return withCause(ErrUnavailable, e)
	}
	defer res.Body.Close()
	ids, caching := res.Header.Values("X-Request-ID"), res.Header.Values("Cache-Control")
	if len(ids) != 1 || ids[0] != rid || len(caching) != 1 || caching[0] != "no-store" {
		return ErrInvalid
	}
	media, _, e := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if e != nil {
		return withCause(ErrInvalid, e)
	}
	if media != "application/json" {
		return ErrInvalid
	}
	raw, e := io.ReadAll(io.LimitReader(res.Body, (2<<20)+1))
	if e != nil {
		return withCause(ErrUnavailable, e)
	}
	if len(raw) > 2<<20 {
		return ErrUnavailable
	}
	var env struct {
		Code    *int            `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if strict(raw, &env) != nil || env.Code == nil || env.Message == "" || len(env.Data) == 0 {
		return ErrInvalid
	}
	// 202 仅表示原封存请求已持久受理：严格信封后记为受理中，
	// 不解码为成功回执、不展示成功、不生成已接纳版本 Ref，继续按原键查证。
	if res.StatusCode == 202 {
		if *env.Code != 0 || env.Message != "success" || string(env.Data) == "null" {
			return ErrInvalid
		}
		return withCause(ErrAcceptedPending, RemoteFault{res.StatusCode, *env.Code})
	}
	if res.StatusCode != 200 {
		if *env.Code/1000 != res.StatusCode || string(env.Data) != "null" {
			return ErrInvalid
		}
		return specconst.Wrap(*env.Code, RemoteFault{res.StatusCode, *env.Code})
	}
	if *env.Code != 0 || env.Message != "success" || string(env.Data) == "null" {
		return ErrInvalid
	}
	if strict(env.Data, out) != nil {
		return ErrInvalid
	}
	return nil
}
func claimPath(c Claim) (string, error) {
	if !c.valid() || !pathID(c.Task) || !pathID(c.ID) {
		return "", ErrInvalid
	}
	return "/internal/v1/worker-tasks/" + c.Task + "/claims/" + c.ID, nil
}
func (c *Client) Pull(ctx context.Context, k string) (Pull, error) {
	var v Pull
	e := c.call(ctx, "POST", "/internal/v1/worker-claims", k, struct{}{}, &v)
	if e == nil && !v.valid() {
		e = ErrInvalid
	}
	return v, e
}
func (c *Client) Read(ctx context.Context, claim Claim) (Claim, error) {
	var v Claim
	p, e := claimPath(claim)
	if e != nil {
		return v, e
	}
	e = c.call(ctx, "GET", p, "", nil, &v)
	if e == nil && (!v.valid() || !v.same(claim)) {
		e = ErrInvalid
	}
	return v, e
}
func (c *Client) Renew(ctx context.Context, k string, claim Claim) (Renewal, error) {
	var v Renewal
	p, e := claimPath(claim)
	if e != nil {
		return v, e
	}
	e = c.call(ctx, "POST", p+"/renewals", k, struct {
		Epoch int64 `json:"epoch"`
	}{claim.Epoch}, &v)
	if e == nil && !v.validFor(claim) {
		e = ErrInvalid
	}
	return v, e
}
func (c *Client) Event(ctx context.Context, k string, claim Claim, event Event) (Task, error) {
	var v Task
	p, e := claimPath(claim)
	if e != nil {
		return v, e
	}
	if event.Epoch != claim.Epoch {
		return v, ErrInvalid
	}
	e = c.call(ctx, "POST", p+"/events", k, struct {
		Event Event `json:"event"`
	}{event}, &v)
	return v, e
}
func (c *Client) Complete(ctx context.Context, k string, claim Claim, result Result) (Task, error) {
	var v Task
	p, e := claimPath(claim)
	if e != nil {
		return v, e
	}
	if !result.valid() || result.Epoch != claim.Epoch {
		return v, ErrInvalid
	}
	e = c.call(ctx, "POST", p+"/results", k, result, &v)
	return v, e
}
