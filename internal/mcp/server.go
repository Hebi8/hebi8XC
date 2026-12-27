package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Hebi8/hebi8XC/internal/buildinfo"
)

const (
	defaultSessionsTimeout = 15 * time.Second
	defaultSearchTimeout   = 12 * time.Second
	defaultShowTimeout     = 60 * time.Second
	defaultEOFDrainTimeout = 5 * time.Second
)

// ControlClient is the subset of *control.Client used by the MCP server.
type ControlClient interface {
	Get(ctx context.Context, path string, out any) error
}

// Config configures an MCP Server.
type Config struct {
	Client          ControlClient
	ServerVersion   string
	Now             func() time.Time
	SessionsTimeout time.Duration
	SearchTimeout   time.Duration
	ShowTimeout     time.Duration
	EOFDrainTimeout time.Duration
}

// Server serves read-only h8c MCP tools over JSON-RPC 2.0 stdio streams.
type Server struct {
	client          ControlClient
	serverVersion   string
	now             func() time.Time
	sessionsTimeout time.Duration
	searchTimeout   time.Duration
	showTimeout     time.Duration
	eofDrainTimeout time.Duration
}

// New constructs a Server with defaults filled in.
func New(cfg Config) *Server {
	version := cfg.ServerVersion
	if version == "" {
		version = buildinfo.String()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	sessionsTimeout := cfg.SessionsTimeout
	if sessionsTimeout <= 0 {
		sessionsTimeout = defaultSessionsTimeout
	}
	searchTimeout := cfg.SearchTimeout
	if searchTimeout <= 0 {
		searchTimeout = defaultSearchTimeout
	}
	showTimeout := cfg.ShowTimeout
	if showTimeout <= 0 {
		showTimeout = defaultShowTimeout
	}
	eofDrainTimeout := cfg.EOFDrainTimeout
	if eofDrainTimeout <= 0 {
		eofDrainTimeout = defaultEOFDrainTimeout
	}
	return &Server{
		client:          cfg.Client,
		serverVersion:   version,
		now:             now,
		sessionsTimeout: sessionsTimeout,
		searchTimeout:   searchTimeout,
		showTimeout:     showTimeout,
		eofDrainTimeout: eofDrainTimeout,
	}
}

type frameResult struct {
	raw  []byte
	mode framingMode
	err  error
}

type inFlightReq struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

type connState struct {
	server *Server
	ctx    context.Context
	cancel context.CancelFunc

	bw      *bufio.Writer
	writeMu sync.Mutex

	mu       sync.Mutex
	protoVer string
	inFlight map[string]*inFlightReq
	writeErr error

	wg sync.WaitGroup
}

func (c *connState) setProtocolVersion(v string) {
	c.mu.Lock()
	c.protoVer = v
	c.mu.Unlock()
}

func (c *connState) protocolVersion() string {
	c.mu.Lock()
	v := c.protoVer
	c.mu.Unlock()
	return v
}

func (c *connState) register(idKey string) (context.Context, *inFlightReq) {
	reqCtx, cancel := context.WithCancel(c.ctx)
	entry := &inFlightReq{cancel: cancel}
	c.mu.Lock()
	c.inFlight[idKey] = entry
	c.mu.Unlock()
	return reqCtx, entry
}

func (c *connState) unregister(idKey string, entry *inFlightReq) {
	c.mu.Lock()
	if c.inFlight[idKey] == entry {
		delete(c.inFlight, idKey)
	}
	c.mu.Unlock()
}

func (c *connState) cancelRequest(idKey string) {
	c.mu.Lock()
	entry := c.inFlight[idKey]
	c.mu.Unlock()
	if entry != nil {
		entry.cancelled.Store(true)
		entry.cancel()
	}
}

func (c *connState) write(mode framingMode, v any) {
	c.writeMu.Lock()
	err := writeFrame(c.bw, mode, v)
	c.writeMu.Unlock()
	if err != nil {
		c.mu.Lock()
		if c.writeErr == nil {
			c.writeErr = err
		}
		c.mu.Unlock()
		c.cancel()
	}
}

func (c *connState) getWriteErr() error {
	c.mu.Lock()
	err := c.writeErr
	c.mu.Unlock()
	return err
}

// Serve reads JSON-RPC 2.0 messages from in and writes responses to out until
// EOF or context cancellation. It writes only valid JSON-RPC frames to out.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	connCtx, cancelAll := context.WithCancel(ctx)
	state := &connState{
		server:   s,
		ctx:      connCtx,
		cancel:   cancelAll,
		bw:       bufio.NewWriterSize(out, 64*1024),
		inFlight: make(map[string]*inFlightReq),
	}

	br := bufio.NewReaderSize(in, 64*1024)
	frames := make(chan frameResult)
	go func() {
		defer close(frames)
		for {
			raw, mode, err := readFrame(br, maxMessageBytes)
			select {
			case frames <- frameResult{raw: raw, mode: mode, err: err}:
			case <-connCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var streamMode framingMode
	var retErr error
	var gotEOF bool

loop:
	for {
		select {
		case <-connCtx.Done():
			retErr = ctx.Err()
			break loop
		case fr, ok := <-frames:
			if !ok {
				gotEOF = true
				break loop
			}
			if connCtx.Err() != nil {
				retErr = ctx.Err()
				break loop
			}
			if fr.err != nil {
				if errors.Is(fr.err, io.EOF) {
					gotEOF = true
				} else {
					retErr = fr.err
					cancelAll()
				}
				break loop
			}
			if streamMode == framingUnknown {
				streamMode = fr.mode
			}
			replyMode := fr.mode
			if replyMode == framingUnknown {
				replyMode = streamMode
			}
			state.dispatchFrame(fr.raw, replyMode)
		}
	}

	if gotEOF && connCtx.Err() == nil {
		drained := make(chan struct{})
		go func() {
			state.wg.Wait()
			close(drained)
		}()
		timer := time.NewTimer(s.eofDrainTimeout)
		select {
		case <-drained:
			timer.Stop()
		case <-connCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				retErr = ctx.Err()
			}
			<-drained
		case <-timer.C:
			cancelAll()
			<-drained
		}
	} else {
		cancelAll()
		state.wg.Wait()
	}
	cancelAll()

	if werr := state.getWriteErr(); werr != nil {
		return werr
	}
	return retErr
}

type parsedItem struct {
	immediate bool
	send      bool
	resp      rpcResponse

	async    bool
	id       json.RawMessage
	idKey    string
	toolName string
	argsRaw  []byte
}

func (c *connState) dispatchFrame(raw []byte, replyMode framingMode) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		c.write(replyMode, errorResponse(nil, errCodeParse, "parse error: malformed JSON"))
		return
	}

	if trimmed[0] == '[' {
		c.dispatchBatch(trimmed, replyMode)
		return
	}

	item := c.parseSingle(trimmed, false)
	if item.immediate {
		if item.send {
			c.write(replyMode, item.resp)
		}
		return
	}

	reqCtx, entry := c.register(item.idKey)
	c.wg.Add(1)
	go func() {
		defer func() {
			c.unregister(item.idKey, entry)
			entry.cancel()
			c.wg.Done()
		}()
		resp := c.server.execToolCall(reqCtx, item.id, item.toolName, item.argsRaw)
		if entry.cancelled.Load() || c.ctx.Err() != nil {
			return
		}
		c.write(replyMode, resp)
	}()
}

func (c *connState) dispatchBatch(trimmed []byte, replyMode framingMode) {
	if c.protocolVersion() == "2025-06-18" {
		c.write(replyMode, errorResponse(nil, errCodeInvalidRequest, "invalid request: batch requests are not supported in protocol version 2025-06-18"))
		return
	}

	var rawItems []json.RawMessage
	if err := json.Unmarshal(trimmed, &rawItems); err != nil {
		c.write(replyMode, errorResponse(nil, errCodeInvalidRequest, "invalid request: "+err.Error()))
		return
	}
	if len(rawItems) == 0 {
		c.write(replyMode, errorResponse(nil, errCodeInvalidRequest, "invalid request: empty batch"))
		return
	}

	type asyncSlot struct {
		item   parsedItem
		reqCtx context.Context
		entry  *inFlightReq
	}

	parsed := make([]parsedItem, len(rawItems))
	slots := make([]*asyncSlot, len(rawItems))
	asyncCount := 0
	for i, rawItem := range rawItems {
		p := c.parseSingle(rawItem, true)
		parsed[i] = p
		if p.async {
			reqCtx, entry := c.register(p.idKey)
			slots[i] = &asyncSlot{item: p, reqCtx: reqCtx, entry: entry}
			asyncCount++
		}
	}

	if asyncCount == 0 {
		resps := make([]rpcResponse, 0, len(parsed))
		for _, p := range parsed {
			if p.send {
				resps = append(resps, p.resp)
			}
		}
		if len(resps) > 0 {
			c.write(replyMode, resps)
		}
		return
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()

		results := make([]rpcResponse, len(parsed))
		present := make([]bool, len(parsed))
		var batchWG sync.WaitGroup
		for i, p := range parsed {
			if p.immediate {
				if p.send {
					results[i] = p.resp
					present[i] = true
				}
				continue
			}
			slot := slots[i]
			batchWG.Add(1)
			go func(idx int, s *asyncSlot) {
				defer func() {
					c.unregister(s.item.idKey, s.entry)
					s.entry.cancel()
					batchWG.Done()
				}()
				resp := c.server.execToolCall(s.reqCtx, s.item.id, s.item.toolName, s.item.argsRaw)
				if s.entry.cancelled.Load() || c.ctx.Err() != nil {
					return
				}
				results[idx] = resp
				present[idx] = true
			}(i, slot)
		}
		batchWG.Wait()

		if c.ctx.Err() != nil {
			return
		}
		out := make([]rpcResponse, 0, len(parsed))
		for i, ok := range present {
			if ok {
				out = append(out, results[i])
			}
		}
		if len(out) > 0 {
			c.write(replyMode, out)
		}
	}()
}

func (c *connState) parseSingle(raw []byte, inBatch bool) parsedItem {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return parsedItem{immediate: true, send: true, resp: errorResponse(nil, errCodeParse, "parse error: malformed JSON")}
	}
	if trimmed[0] != '{' {
		return parsedItem{immediate: true, send: true, resp: errorResponse(nil, errCodeInvalidRequest, "invalid request: expected a JSON object")}
	}

	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		return parsedItem{immediate: true, send: true, resp: errorResponse(nil, errCodeInvalidRequest, "invalid request: "+err.Error())}
	}

	var id json.RawMessage
	var idKey string
	if req.ID.set {
		key, ok := canonicalRequestID(req.ID.raw)
		if !ok {
			return parsedItem{immediate: true, send: true, resp: errorResponse(nil, errCodeInvalidRequest, "invalid request: id must be a string or number")}
		}
		id = bytes.TrimSpace(req.ID.raw)
		idKey = key
	}

	if req.JSONRPC != "2.0" {
		return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeInvalidRequest, "invalid request: jsonrpc must be \"2.0\"")}
	}
	if req.Method == "" {
		return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeInvalidRequest, "invalid request: method is required")}
	}

	// JSON-RPC notifications omit id and never produce a response.
	if !req.ID.set {
		if req.Method == "notifications/cancelled" {
			c.handleCancelled(req.Params)
		}
		return parsedItem{immediate: true, send: false}
	}

	switch req.Method {
	case "initialize":
		if inBatch {
			return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeInvalidRequest, "invalid request: initialize cannot be sent in a batch")}
		}
		resp, negotiated, ok := c.server.handleInitialize(id, req.Params)
		if ok {
			c.setProtocolVersion(negotiated)
		}
		return parsedItem{immediate: true, send: true, resp: resp}
	case "ping":
		if err := validateOptionalObjectParams(req.Params); err != nil {
			return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeInvalidParams, err.Error())}
		}
		return parsedItem{immediate: true, send: true, resp: resultResponse(id, struct{}{})}
	case "tools/list":
		if err := validateOptionalObjectParams(req.Params); err != nil {
			return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeInvalidParams, err.Error())}
		}
		return parsedItem{immediate: true, send: true, resp: resultResponse(id, ListToolsResult{Tools: toolDefs()})}
	case "tools/call":
		toolName, argsRaw, errResp := parseToolsCallParams(id, req.Params)
		if errResp != nil {
			return parsedItem{immediate: true, send: true, resp: *errResp}
		}
		return parsedItem{
			async:    true,
			id:       id,
			idKey:    idKey,
			toolName: toolName,
			argsRaw:  argsRaw,
		}
	default:
		return parsedItem{immediate: true, send: true, resp: errorResponse(id, errCodeMethodNotFound, fmt.Sprintf("method not found: %s", req.Method))}
	}
}

func (c *connState) handleCancelled(rawParams json.RawMessage) {
	trimmed := bytes.TrimSpace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return
	}
	var p cancelledParams
	if err := json.Unmarshal(trimmed, &p); err != nil {
		return
	}
	if key, ok := canonicalRequestID(p.RequestID); ok {
		c.cancelRequest(key)
	}
}

func errorResponse(id json.RawMessage, code int, msg string) rpcResponse {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	}
}

func resultResponse(id json.RawMessage, result any) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	}
}

func validateOptionalObjectParams(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] != '{' {
		return errors.New("invalid params: expected a JSON object")
	}
	return nil
}

func (s *Server) handleInitialize(id json.RawMessage, rawParams json.RawMessage) (rpcResponse, string, bool) {
	if err := validateOptionalObjectParams(rawParams); err != nil {
		return errorResponse(id, errCodeInvalidParams, err.Error()), "", false
	}
	var params InitializeParams
	if trimmed := bytes.TrimSpace(rawParams); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		if err := json.Unmarshal(trimmed, &params); err != nil {
			return errorResponse(id, errCodeInvalidParams, "invalid initialize params: "+err.Error()), "", false
		}
	}
	negotiated := negotiateProtocol(params.ProtocolVersion)
	return resultResponse(id, InitializeResult{
		ProtocolVersion: negotiated,
		Capabilities:    ServerCapabilities{},
		ServerInfo: ServerInfo{
			Name:    "h8c",
			Version: s.serverVersion,
		},
		Instructions: Instructions,
	}), negotiated, true
}
