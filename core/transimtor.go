package core

import (
	"gradeddag/network"
	"math/rand"
	"time"
)

type Transmitor struct {
	sender     *network.Sender
	receiver   *network.Receiver
	recvCh     chan ConsensusMessage
	msgCh      chan *network.NetMessage
	parameters Parameters
	committee  Committee
}

func NewTransmitor(
	sender *network.Sender,
	receiver *network.Receiver,
	parameters Parameters,
	committee Committee,
) *Transmitor {

	tr := &Transmitor{
		sender:     sender,
		receiver:   receiver,
		recvCh:     make(chan ConsensusMessage, 1_000),
		msgCh:      make(chan *network.NetMessage, 1_000),
		parameters: parameters,
		committee:  committee,
	}

	go func() {
		for msg := range tr.msgCh {
			tr.sender.Send(msg)
		}
	}()

	go func() {
		for msg := range tr.receiver.RecvChannel() {
			tr.recvCh <- msg.(ConsensusMessage)
		}
	}()

	return tr
}

func (tr *Transmitor) Send(from, to NodeID, msg ConsensusMessage) error {
	// A crashed node (one of the last CrashedNodes ids) sends no consensus message at all.
	if tr.parameters.CrashedNodes > 0 && int(from) >= tr.committee.Size()-tr.parameters.CrashedNodes {
		return nil
	}

	var addr []string

	if to == NONE {
		addr = tr.committee.BroadCast(from)
	} else {
		addr = append(addr, tr.committee.Address(to))
	}

	// filter
	if tr.parameters.BlockDelayMax > 0 && (msg.MsgType() == GRBCProposeType || msg.MsgType() == CBCProposeType) {
		// Each recipient gets the block after its own delay.
		for _, a := range addr {
			address := []string{a}
			delay := rand.Intn(tr.parameters.BlockDelayMax + 1)
			time.AfterFunc(time.Millisecond*time.Duration(delay), func() {
				tr.msgCh <- &network.NetMessage{
					Msg:     msg,
					Address: address,
				}
			})
		}
	} else if tr.parameters.DDos && (msg.MsgType() == GRBCProposeType || msg.MsgType() == CBCProposeType) {
		time.AfterFunc(time.Millisecond*time.Duration(tr.parameters.NetwrokDelay), func() {
			tr.msgCh <- &network.NetMessage{
				Msg:     msg,
				Address: addr,
			}
		})
	} else {
		tr.msgCh <- &network.NetMessage{
			Msg:     msg,
			Address: addr,
		}
	}

	return nil
}

func (tr *Transmitor) Recv() ConsensusMessage {
	return <-tr.recvCh
}

func (tr *Transmitor) RecvChannel() chan ConsensusMessage {
	return tr.recvCh
}
