package server

// Handler processes incoming messages and returns a response.
type Handler interface {
	HandleMessage(conn *ServerConn, request []byte) ([]byte, error)
}

// HandlerFunc is an adapter to allow the use of ordinary functions as Handlers.
type HandlerFunc func(conn *ServerConn, request []byte) ([]byte, error)

// HandleMessage calls f with the connection and request.
func (f HandlerFunc) HandleMessage(c *ServerConn, request []byte) ([]byte, error) {
	return f(c, request)
}

// HeaderHandler is an optional extension of Handler. If the Handler passed to
// NewServer also implements HeaderHandler, Server calls HandleMessageWithHeader
// with a read-only view of the incoming message header alongside the request
// payload, while still echoing the header automatically on the response.
//
// Both header and request are valid until HandleMessageWithHeader returns.
// Implementations must not mutate header, as the writer echoes those bytes
// verbatim.
type HeaderHandler interface {
	HandleMessageWithHeader(conn *ServerConn, header, request []byte) ([]byte, error)
}

// HeaderHandlerFunc adapts a function accepting (conn, header, request) to
// both Handler and HeaderHandler.
type HeaderHandlerFunc func(conn *ServerConn, header, request []byte) ([]byte, error)

// HandleMessage calls f with a nil header and request.
func (f HeaderHandlerFunc) HandleMessage(c *ServerConn, request []byte) ([]byte, error) {
	return f(c, nil, request)
}

// HandleMessageWithHeader calls f with the connection, header, and request.
func (f HeaderHandlerFunc) HandleMessageWithHeader(c *ServerConn, header, request []byte) ([]byte, error) {
	return f(c, header, request)
}
