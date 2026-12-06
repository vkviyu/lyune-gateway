module github.com/vkviyu/lyune-gateway/validation/client-agent

go 1.25.1

require (
	github.com/quic-go/quic-go v0.59.0
	github.com/vkviyu/lyune-gateway/validation/sdk v0.0.0
	golang.org/x/net v0.48.0
)

require (
	golang.org/x/crypto v0.46.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
)

replace github.com/vkviyu/lyune-gateway/validation/sdk => ../sdk
