package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var md5Mutex sync.Mutex

func ExecutePipeline(jobs ...job) {
	if len(jobs) == 0 {
		return
	}

	in := make(chan interface{})
	for _, j := range jobs {
		out := make(chan interface{})
		go j(in, out)
		in = out
	}
	close(in)
}

func SingleHash(in, out chan interface{}) {
	var wg sync.WaitGroup
	for data := range in {
		wg.Add(1)
		go func(val interface{}) {
			defer wg.Done()
			strVal := fmt.Sprint(val)
			var wgIn sync.WaitGroup
			wgIn.Add(2)
			var crc32, crc32md5 string

			go func() {
				defer wgIn.Done()
				crc32 = DataSignerCrc32(strVal)
			}()

			go func() {
				defer wgIn.Done()
				md5Mutex.Lock()
				md5Data := DataSignerMd5(strVal)
				md5Mutex.Unlock()
				crc32md5 = DataSignerCrc32(md5Data)
			}()
			wgIn.Wait()
			out <- crc32 + "~" + crc32md5
		}(data)
	}
	wg.Wait()
	close(out)
}
func MultiHash(in, out chan interface{}) {
	var wg sync.WaitGroup
	for data := range in {
		wg.Add(1)

		go func(val string) {
			defer wg.Done()
			result := make([]string, 6)
			var wgin sync.WaitGroup

			for i := 0; i < 6; i++ {
				wgin.Add(1)
				go func(th int) {
					defer wgin.Done()
					result[th] = DataSignerCrc32(strconv.Itoa(th) + val)
				}(i)
			}
			wgin.Wait()
			out <- strings.Join(result, "")
		}(data.(string))
	}
	wg.Wait()
	close(out)
}
func CombineResults(in, out chan interface{}) {
	res := make([]string, 0)
	for i := range in {
		res = append(res, i.(string))
	}
	sort.Strings(res)
	result := strings.Join(res, "_")
	out <- result
	close(out)
}
