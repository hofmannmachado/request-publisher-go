package mq

import (
	"context"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Client mantém conexão e canal de publicação no RabbitMQ.
type Client struct {
	host       string
	port       int
	user       string
	pass       string
	vhost      string
	exchange   string
	routingKey string

	mu       sync.Mutex
	conn     *amqp.Connection
	ch       *amqp.Channel
	acks     <-chan amqp.Confirmation
	returns  <-chan amqp.Return
	closeErr <-chan *amqp.Error
}

// New cria o client, conecta e prepara para publicar.
func New(host string, port int, user, pass, vhost, exchange, routingKey string) (*Client, error) {
	c := &Client{
		host:       host,
		port:       port,
		user:       user,
		pass:       pass,
		vhost:      vhost,
		exchange:   exchange,
		routingKey: routingKey,
	}

	if err := c.connect(); err != nil {
		return nil, err
	}

	return c, nil
}

// connect (re)abre a conexão e o canal de publish e registra confirm/return.
// IMPORTANTE: só deve ser chamada com c.mu já travado.
func (c *Client) connect() error {
	// Fechar recursos antigos se existirem.
	if c.ch != nil {
		_ = c.ch.Close()
		c.ch = nil
	}
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}

	amqpURL := fmt.Sprintf(
		"amqp://%s:%s@%s:%d/%s",
		c.user,
		c.pass,
		c.host,
		c.port,
		c.vhost,
	)

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return fmt.Errorf("rabbitmq dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("rabbitmq channel: %w", err)
	}

	// Liga publisher confirms
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("rabbitmq confirm mode: %w", err)
	}

	acks := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	closeErr := ch.NotifyClose(make(chan *amqp.Error, 1))

	c.conn = conn
	c.ch = ch
	c.acks = acks
	c.returns = returns
	c.closeErr = closeErr

	return nil
}

// publishOnce envia UMA mensagem e espera a confirmação
// dessa mensagem especificamente.
//
// Ela garante 3 coisas antes de dizer "sucesso":
//  1. O broker aceitou o publish (ACK, não NACK).
//  2. O canal não morreu.
//  3. A mensagem foi roteada para pelo menos uma fila (ou seja, não rolou NO_ROUTE).
//
// Se routingKey não casar com nenhuma fila, o RabbitMQ vai:
//   - aceitar o publish,
//   - mandar um basic.return (NotifyReturn) dizendo NO_ROUTE,
//   - enviar também uma confirmação (ACK).
//
// Nós tratamos isso como erro.
func (c *Client) publishOnce(ctx context.Context, body []byte) error {
	if c.ch == nil {
		return fmt.Errorf("channel is not open")
	}

	// Publish com mandatory=true para detectar NO_ROUTE
	err := c.ch.PublishWithContext(
		ctx,
		c.exchange,
		c.routingKey,
		true,  // mandatory -> se não rotear, vamos receber em NotifyReturn
		false, // immediate (deprecated, manter false)
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
	if err != nil {
		return fmt.Errorf("basic.publish send failed: %w", err)
	}

	// Agora precisamos esperar pelos sinais do broker sobre ESSA publicação.
	// Possíveis sinais:
	//   - returns: mensagem não roteou
	//   - acks:    confirmação do broker (ack/nack)
	//   - closeErr: canal/conn caiu
	//   - ctx.Done(): timeout/cancel externo
	//
	// Atenção: o broker pode mandar RETURN e depois ACK, ou ACK e depois RETURN.
	// Então precisamos consumir eventos até saber o estado final.
	sawReturn := false
	var returnInfo amqp.Return

	for {
		select {
		case ret, ok := <-c.returns:
			if !ok {
				return fmt.Errorf("return channel closed unexpectedly")
			}
			// mandatory=true e não roteou pra nenhuma fila
			sawReturn = true
			returnInfo = ret
			// NÃO retornamos agora. Ainda precisamos consumir o ACK
			// referente a essa mensagem para limpar o estado interno.

		case conf, ok := <-c.acks:
			if !ok {
				return fmt.Errorf("publish confirm channel closed")
			}
			if !conf.Ack {
				return fmt.Errorf("message nacked by broker")
			}

			// ACK recebido. Se tivemos RETURN antes, significa NO_ROUTE.
			if sawReturn {
				return fmt.Errorf(
					"unroutable message returned by broker (replyCode=%d replyText=%q exchange=%q routingKey=%q)",
					returnInfo.ReplyCode,
					returnInfo.ReplyText,
					returnInfo.Exchange,
					returnInfo.RoutingKey,
				)
			}

			// ACK sem RETURN => sucesso
			return nil

		case amqpErr, ok := <-c.closeErr:
			if ok && amqpErr != nil {
				return fmt.Errorf("channel closed by broker: %s", amqpErr)
			}
			return fmt.Errorf("channel closed unexpectedly")

		case <-ctx.Done():
			return fmt.Errorf("publish context canceled: %w", ctx.Err())
		}
	}
}

// Publish é a função pública chamada pelo app.
// Ela garante publicação confiável COM reconexão automática.
//
// Fluxo:
//  1. trava o mutex para garantir que só 1 publish ocorre de cada vez
//     (isso evita ter que correlacionar delivery tags entre publicações concorrentes).
//  2. tenta publishOnce()
//  3. se falhar, tenta reconectar e publicar de novo
//  4. retorna erro se mesmo assim falhar
func (c *Client) Publish(ctx context.Context, body []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1ª tentativa
	err := c.publishOnce(ctx, body)
	if err == nil {
		return nil
	}

	// reconecta e tenta de novo
	if recErr := c.connect(); recErr != nil {
		return fmt.Errorf("publish failed (%v) and reconnect failed (%v)", err, recErr)
	}

	err2 := c.publishOnce(ctx, body)
	if err2 != nil {
		return fmt.Errorf("publish failed after reconnect: %w", err2)
	}

	return nil
}

// Close encerra canal e conexão.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.ch != nil {
		_ = c.ch.Close()
		c.ch = nil
	}
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}
