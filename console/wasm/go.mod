module github.com/donutnomad/tenuto/console/wasm

go 1.27

toolchain go1.27.4

require (
	github.com/donutnomad/tenuto v0.0.0
	github.com/donutnomad/wlang v0.0.0-20261230095439-4a399f49b200
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/shopspring/decimal v1.4.0 // indirect
	golang.org/x/mod v0.41.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/tools v0.51.0 // indirect
)

replace github.com/donutnomad/tenuto => ../..
