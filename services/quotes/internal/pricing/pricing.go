package pricing

func DiscountCents(amount int64) int64 {
	if amount <= 0 {
		return 0
	}
	return amount / 10
}
