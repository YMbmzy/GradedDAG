package pool

import (
	"encoding/binary"
	"gradeddag/logger"
	"math/rand"
	"time"
)

type txQueue struct {
	queue          []Transaction
	batchChannel   chan Batch
	requestChannel chan chan Batch
	maxQueueSize   int
	batchSize      int
	N              int
	Id             int
	bcnt           int
}

func newTxQueue(
	maxQueueSize, batchSize int,
	batchChannel chan Batch,
	N, Id int,
) *txQueue {
	r := &txQueue{
		queue:          make([]Transaction, 0, batchSize),
		batchChannel:   batchChannel,
		requestChannel: make(chan chan Batch),
		maxQueueSize:   maxQueueSize,
		batchSize:      batchSize,
		N:              N,
		Id:             Id,
		bcnt:           0,
	}
	return r
}

func (q *txQueue) run(txChannel <-chan Transaction) {
	for {
		select {
		case tx := <-txChannel:
			if len(q.queue) >= q.maxQueueSize {
				logger.Warn.Println("Transaction pool is full")
				continue
			}
			q.queue = append(q.queue, tx)
			if len(q.queue) >= q.batchSize {
				q.batchChannel <- q.make()
			}
		case reply := <-q.requestChannel:
			// A block is being proposed and no full batch is ready: seal what we have.
			reply <- q.make()
		}
	}
}

func (q *txQueue) make() Batch {
	if len(q.queue) == 0 {
		return Batch{ID: -1}
	}
	batch := Batch{
		ID:  q.Id + q.N*q.bcnt,
		Txs: q.queue,
	}
	q.queue = make([]Transaction, 0, q.batchSize)
	q.bcnt++

	//BenchMark print batch size and the sample txs it contains
	size := 0
	for _, tx := range batch.Txs {
		size += len(tx)
		// Sample txs start with 0, followed by their id.
		if len(tx) > 8 && tx[0] == 0 {
			logger.Info.Printf("Batch %d contains sample tx %d\n", batch.ID, binary.BigEndian.Uint64(tx[1:9]))
		}
	}
	logger.Info.Printf("Batch %d contains %d B\n", batch.ID, size)
	return batch
}

func (q *txQueue) get() Batch {
	select {
	case batch := <-q.batchChannel:
		return batch
	default:
		reply := make(chan Batch, 1)
		q.requestChannel <- reply
		return <-reply
	}
}

// func (q *TxQueue)

const PRECISION = 20 // Sample precision.
const BURST_DURATION = 1000 / PRECISION

type txMaker struct {
	txSize int
	rate   int
}

func newTxMaker(txSize, rate int) *txMaker {
	return &txMaker{
		txSize: txSize,
		rate:   rate,
	}
}

// run mirrors the Rust benchmark client: every burst contains one sample tx.
func (maker *txMaker) run(txChannel chan<- Transaction) {
	burst := maker.rate / PRECISION
	if burst == 0 || maker.txSize < 9 {
		logger.Error.Println("Transaction rate must be at least 20 tx/s and size at least 9 B")
		return
	}

	//BenchMark print the client configuration
	logger.Info.Printf("Transactions size: %d B\n", maker.txSize)
	logger.Info.Printf("Transactions rate: %d tx/s\n", maker.rate)

	ticker := time.NewTicker(time.Millisecond * BURST_DURATION)
	counter, r := 0, rand.Uint64()
	logger.Info.Println("Start sending transactions")
	for range ticker.C {
		now := time.Now()
		for x := 0; x < burst; x++ {
			tx := make(Transaction, maker.txSize)
			if x == counter%burst {
				//BenchMark print sample tx send time
				logger.Info.Printf("Sending sample transaction %d\n", counter)
				tx[0] = 0 // Sample txs start with 0.
				binary.BigEndian.PutUint64(tx[1:9], uint64(counter))
			} else {
				r++
				tx[0] = 1 // Standard txs start with 1.
				binary.BigEndian.PutUint64(tx[1:9], r)
			}
			txChannel <- tx
		}
		if time.Since(now) > time.Millisecond*BURST_DURATION {
			logger.Warn.Println("Transaction rate too high for this client")
		}
		counter++
	}
}

type Pool struct {
	parameters   Parameters
	queue        *txQueue
	maker        *txMaker
	txChannel    chan Transaction
	batchChannel chan Batch
}

func NewPool(parameters Parameters, N, Id int) *Pool {

	logger.Info.Printf(
		"Transaction pool queue capacity set to %d \n",
		parameters.MaxQueueSize,
	)
	logger.Info.Printf(
		"Transaction pool tx size set to %d \n",
		parameters.TxSize,
	)
	logger.Info.Printf(
		"Transaction pool batch size set to %d \n",
		parameters.BatchSize,
	)
	logger.Info.Printf(
		"Transaction pool tx rate set to %d \n",
		parameters.Rate,
	)

	batchChannel, txChannel := make(chan Batch, 1_000), make(chan Transaction, 10_000)
	p := &Pool{
		parameters:   parameters,
		txChannel:    txChannel,
		batchChannel: batchChannel,
	}

	p.queue = newTxQueue(
		parameters.MaxQueueSize,
		parameters.BatchSize,
		batchChannel,
		N,
		Id,
	)

	p.maker = newTxMaker(
		parameters.TxSize,
		parameters.Rate,
	)

	return p
}

func (p *Pool) Run() {
	go p.queue.run(p.txChannel)
	go p.maker.run(p.txChannel)
}

func (p *Pool) GetBatch() Batch {
	return p.queue.get()
}
