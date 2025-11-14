package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

/*

Балансировщик нагрузки
У вас есть приложение с микросервисной архитектурой.
Микросервис можно абстрагировать с помощью интерфейса Backend.

Есть приложение с микросервисной архитектурой. Микросервис можно абстрагировать с помощью интерфейса Backend.
Для доступа к одному экземпляру микросервиса можно использоват тип BackendImpl, который уже реализован.
Для каждого микросервиса есть несколько десятков запущенных экземпляров, каждый из которых доступен по своему адресу addr.
Однако отдельные экземпляры микросервиса ненадежны: они могут падать, быть недоступными либо перегруженными.

— исключать постоянно сбоящие экземпляры (после N ошибок) из балансировки, через некоторое время (после K секунд) возвращать назад

*/

const (
	MaxErrors = 5
	Delay     = time.Minute
)

type Request interface{}

type Response interface{}

type Backend interface {
	Invoke(ctx context.Context, req Request) (Response, error)
}

type ErrorChecker struct {
	errorCounter  int
	lastLimestamp time.Time
}

type Balancer struct {
	backends     []Backend
	balancerId   int
	errorChecker []ErrorChecker
	mu           sync.Mutex
}

func (b *Balancer) Invoke(ctx context.Context, req Request) (Response, error) {
	l := len(b.backends)

	for i := 0; i < l; i++ {
		// 1 лок
		b.mu.Lock()
		// Пофиксил переполнение
		b.balancerId = (b.balancerId + 1) % l
		index := b.balancerId

		ec := &b.errorChecker[index]

		if ec.errorCounter >= MaxErrors {
			if time.Since(ec.lastLimestamp) > Delay {
				// Сбрасываем делей для балансера
				ec.errorCounter = 0
			} else {
				// 1 анлок условный
				b.mu.Unlock()
				continue
			}
		}

		// 1 анлок безусловный
		b.mu.Unlock()

		resp, err := b.backends[index].Invoke(ctx, req)

		// Если в ответе словили ошибку, то лочимся, инкрементим счетчик ошибок и ставим текущее время
		// 2 лок
		b.mu.Lock()
		if err != nil {
			ec.errorCounter++
			ec.lastLimestamp = time.Now()
			// 2 анлок условный
			b.mu.Unlock()
			continue
		}

		ec.errorCounter = 0
		// Время, наверное, нет смысла обновлять тут, при ошибке всё равно перезапишется
		// 2 анлок безусловный
		b.mu.Unlock()
		return resp, nil
	}

	// А если кончились все бэкенды, мы что делаем?
	// Я пока вывожу сообщение об этом
	// Или нам надо гонять по кругу, пока не освободится какой-нибудь?
	return nil, fmt.Errorf("Нет доступных бэкендов")

	// TODO handle success or error (update errorChecker)
	// TODO it's concurrent
}

func NewBalancer(backends []Backend) *Balancer {
	return &Balancer{backends: backends, errorChecker: make([]ErrorChecker, len(backends))}
}
