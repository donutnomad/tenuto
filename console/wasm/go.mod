module github.com/donutnomad/tenuto/console/wasm

go 1.27

toolchain go1.27.4

require github.com/donutnomad/tenuto v0.0.0

require (
	github.com/donutnomad/wlang v0.0.0-20261230095439-4a399f49b200 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/shopspring/decimal v1.4.0 // indirect
)

replace github.com/donutnomad/tenuto => ../..
