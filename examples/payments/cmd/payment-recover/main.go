package main

import (
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/examples/payments/recover/httpcmd"
	payworker "example.com/backend/examples/payments/worker"
)

func main() {
	httpcmd.Main("payments", func() (payrecover.Handler, error) {
		return payrecover.Handler{
			OnSettledTx: payworker.RecordFactTx,
			CheckAccess: payworker.CheckFactAccess,
		}, nil
	})
}
