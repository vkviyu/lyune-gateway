module github.com/vkviyu/lyune-gateway/validation/reactor/examples/im-sqlite

go 1.27.4

require (
	github.com/vkviyu/lyune-gateway/validation/reactor v0.0.0
	github.com/vkviyu/lyune-gateway/validation/sdk v0.0.0
	golang.org/x/crypto v0.53.0
	modernc.org/sqlite v1.57.0
)

require (
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.18.5 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/nats-io/nats.go v1.53.0 // indirect
	github.com/nats-io/nkeys v0.4.17 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/quic-go/quic-go v0.59.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/net v0.56.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	modernc.org/libc v1.74.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

replace github.com/vkviyu/lyune-gateway/validation/sdk => ../../../sdk

replace github.com/vkviyu/lyune-gateway/validation/reactor => ../..
