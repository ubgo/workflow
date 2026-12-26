module example.com/shop

go 1.24.0

require (
	example.com/sdk v0.0.0
	github.com/ubgo/workflow v0.0.0
)

replace (
	example.com/sdk => ../sdk
	github.com/ubgo/workflow => ../../..
)
