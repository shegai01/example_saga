package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ibm/sarama"
)

type Consumer struct {
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {

}
func (c *Consumer) CleanUp(sarama.ConsumerGroupSession) error {
	return nil
}
func (c *Consumer) ConsumerClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		var msg OrderInfo
		err := json.Unmarshal(message.Value, &msg)
		if err != nil {
			fmt.Errorf("json.Unmarshal %w", err)
		}
		fmt.Printf("msg %d", msg.UserID)
		session.MarkMessage("message", "")
	}
	return nil
}

func subscribe(ctx context.Context, topic string, consumerGroup sarama.ConsumerGroup) error {
	consumer := Consumer{}
	go func() {
		for {
			if err := consumerGroup.Consume(ctx, []string{topic}, &consumer); err != nil {
				fmt.Printf("error %v", err)
			}
			if ctx.Err() != nil {
				return
			}
		}

	}()
	return nil
}
