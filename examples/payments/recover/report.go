package payrecover

func (s paymentSnapshot) report(h Handler) Report {
	p := s.payment
	r := Report{
		PaymentID:         p.paymentID,
		TenantID:          p.TenantID,
		ReservationID:     p.ReservationID,
		OrderID:           p.OrderID,
		AmountMinor:       p.AmountMinor,
		Currency:          p.Currency,
		PayBy:             p.PayBy,
		Status:            string(p.Status),
		DedupeScope:       p.DedupeScope,
		DispatchCount:     p.DispatchCount,
		InquiryCount:      p.InquiryCount,
		FirstDispatchedAt: p.FirstDispatchedAt,
		LastDispatchedAt:  p.LastDispatchedAt,
		LastInquiredAt:    p.LastInquiredAt,
		UncertainSince:    p.UncertainSince,
		NotFoundSince:     p.NotFoundSince,
		HadUncertain:      p.hadUncertain(),
		WithinPayWindow:   p.DBNow.Before(p.PayBy),
		ProviderName:      p.ProviderName,
		ProviderChargeID:  p.ProviderChargeID,
		DeclineCode:       p.DeclineCode,
		EvidenceSource:    p.EvidenceSource,
		OutcomeEventID:    p.OutcomeEventID,
		LastErrorCode:     p.LastErrorCode,
		JobState:          JobStateMissing,
		JobCount:          len(s.jobs),
		OperatorRequeues:  s.prior.operatorRequeues,
		Closed:            p.Status.isTerminal(),
		Decisions:         s.prior.records,
	}
	if p.RiverJobID != nil {
		r.RiverJobID = *p.RiverJobID
	}
	if s.primary != nil {
		r.RiverJobID = s.primary.ID
		r.JobState = string(s.primary.State)
		r.JobAttempt = s.primary.Attempt
		r.JobMaxAttempts = s.primary.MaxAttempts
		r.OpRef = s.primary.opRef()
	}
	if h.Provider != nil {
		caps := h.Provider.Capabilities()
		if p.DedupeScope != "" && caps.DedupeScope != "" {
			r.ScopeMatches = new(p.DedupeScope == caps.DedupeScope)
		}
		if effective, ok := p.effectiveUncertain(); ok && p.hadUncertain() {
			r.WithinDedupeWindow = new(caps.IdempotencyWindow > 0 && p.DBNow.Sub(effective) < caps.IdempotencyWindow)
		}
	}
	return r
}
