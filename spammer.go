package main

import (
	"fmt"
	"sort"
	"sync"
)

func RunPipeline(cmds ...cmd) {
	if len(cmds) == 0 {
		return
	}

	var in chan interface{}
	for _, c := range cmds {
		out := make(chan interface{})
		go func(c cmd, in, out chan interface{}) {
			c(in, out)
			close(out)
		}(c, in, out)
		in = out
	}

	for range in {
	}
}

func SelectUsers(in, out chan interface{}) {
	var wg sync.WaitGroup
	usersCh := make(chan User)

	go func() {
		for raw := range in {
			email := fmt.Sprintf("%v", raw)
			wg.Add(1)
			go func(e string) {
				defer wg.Done()
				u := GetUser(e)
				usersCh <- u
			}(email)
		}
		wg.Wait()
		close(usersCh)
	}()

	seen := make(map[uint64]bool)
	for u := range usersCh {
		if !seen[u.ID] {
			seen[u.ID] = true
			out <- u
		}
	}
}

func SelectMessages(in, out chan interface{}) {
	var wg sync.WaitGroup
	batch := make([]User, 0, GetMessagesMaxUsersBatch)

	sendBatch := func(users []User) {
		if len(users) == 0 {
			return
		}
		usersCopy := make([]User, len(users))
		copy(usersCopy, users)
		wg.Add(1)
		go func(us []User) {
			defer wg.Done()
			msgs, err := GetMessages(us...)
			if err == nil {
				for _, m := range msgs {
					out <- m
				}
			}
		}(usersCopy)
	}

	for raw := range in {
		u := raw.(User)
		batch = append(batch, u)
		if len(batch) == GetMessagesMaxUsersBatch {
			sendBatch(batch)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		sendBatch(batch)
	}
	wg.Wait()
}

func CheckSpam(in, out chan interface{}) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, HasSpamMaxAsyncRequests)

	for raw := range in {
		id := raw.(MsgID)
		wg.Add(1)
		sem <- struct{}{}
		go func(m MsgID) {
			defer wg.Done()
			defer func() { <-sem }()
			ok, err := HasSpam(m)
			if err == nil {
				out <- MsgData{ID: m, HasSpam: ok}
			} else {
				out <- MsgData{ID: m, HasSpam: true}
			}
		}(id)
	}

	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	var results []MsgData
	for raw := range in {
		results = append(results, raw.(MsgData))
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].HasSpam != results[j].HasSpam {
			return results[i].HasSpam && !results[j].HasSpam
		}
		return uint64(results[i].ID) < uint64(results[j].ID)
	})
	for _, r := range results {
		out <- fmt.Sprintf("%t %d", r.HasSpam, uint64(r.ID))
	}
}
