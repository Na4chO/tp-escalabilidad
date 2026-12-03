package middleware

type ExchangeMiddleware struct {
	*connection
	exchange string
	topics   []string
}

func NewExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings, queueName string) (Router, error) {
	return newExchangeMiddleware(exchange, keys, connectionSettings, queueName, false)
}

func NewExclusiveExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings, queueName string) (Router, error) {
	return newExchangeMiddleware(exchange, keys, connectionSettings, queueName, true)
}

func newExchangeMiddleware(exchange string, keys []string, settings ConnSettings, queueName string, exclusive bool) (Router, error) {
	c, err := dial(settings)
	if err != nil {
		return nil, err
	}
	if err := c.channel.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		_ = c.Close()
		return nil, c.wrap(err)
	}

	em := &ExchangeMiddleware{connection: c, exchange: exchange, topics: keys}
	if queueName != "" {
		if err := em.declareBoundQueue(queueName, exclusive, keys); err != nil {
			_ = c.Close()
			return nil, err
		}
		c.queue = queueName
	}
	return em, nil
}

func (em *ExchangeMiddleware) DeclareBoundQueue(queueName string, keys ...string) error {
	return em.declareBoundQueue(queueName, false, keys)
}

func (em *ExchangeMiddleware) declareBoundQueue(queueName string, exclusive bool, keys []string) error {
	if err := em.declareQueue(queueName, exclusive); err != nil {
		return err
	}
	for _, key := range keys {
		if err := em.channel.QueueBind(queueName, key, em.exchange, false, nil); err != nil {
			return em.wrap(err)
		}
	}
	return nil
}

func (em *ExchangeMiddleware) Send(msg Message) error {
	for _, topic := range em.topics {
		if err := em.publish(em.exchange, topic, msg); err != nil {
			return err
		}
	}
	return nil
}

func (em *ExchangeMiddleware) SendTo(topic string, msg Message) error {
	return em.publish(em.exchange, topic, msg)
}
