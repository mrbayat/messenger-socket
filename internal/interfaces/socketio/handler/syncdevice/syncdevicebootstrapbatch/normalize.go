package syncdevicebootstrapbatch

// normalize shapes a VALIDATED payload into what is forwarded to the
// service. Call it only after validate() passed.
//
//   - A nil conversations list becomes [] so an empty batch carries an
//     empty array, never "null".
//   - Each message's systemPayload is reduced to what its chat type
//     forwards (see systemPayloadPolicy.forwarded).
//
// Chat-type-dependent shaping belongs in chatRules, not here.
func (p *batchPayload) normalize() {
	if p.Conversations == nil {
		p.Conversations = []conversation{}
	}
	for i := range p.Conversations {
		p.Conversations[i].normalize()
	}
}

func (c *conversation) normalize() {
	// validate() guarantees the chat type is known. If it ever is not,
	// the zero rules forward nothing type-specific, which is the safe
	// side.
	rules, _ := c.rules()
	for j := range c.Messages {
		m := &c.Messages[j]
		m.SystemPayload = rules.systemPayload.forwarded(*m)
	}
}
