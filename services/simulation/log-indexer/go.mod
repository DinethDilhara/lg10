module lgten/log-indexer

go 1.23.0

require (
	github.com/segmentio/kafka-go v0.4.48
	lgten/contracts v0.0.0
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.2 // indirect
	golang.org/x/text v0.14.0 // indirect
)

replace lgten/contracts => ../../../packages/contracts
