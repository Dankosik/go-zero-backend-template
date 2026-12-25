package main

import (
	"example.com/backend/examples/payments/events/outcome"
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/examples/payments/recover/httpcmd"
)

func main() {
	httpcmd.Main("payments", func() (payrecover.Handler, error) {
		onSettled, err := outcome.NewOnSettledTx()
		if err != nil {
			return payrecover.Handler{}, err
		}
		return payrecover.Handler{
			OnSettledTx: onSettled,
			CheckAccess: outcome.CheckAccess,
		}, nil
	})
}
