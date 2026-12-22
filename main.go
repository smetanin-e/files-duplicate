package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
)

type hashResult struct {
	path string
	hash string
	err  error
}

func main() {
	// ВВОД: Читаем флаг --dir из терминала (по умолчанию текущая папка ".")
	targetDir := flag.String("dir", ".", "Путь к папке поика дубликатов")
	verbose := flag.Bool("verbose", false, "Показывать каждый проверяемый файл")
	flag.Parse()
	fmt.Printf("Сканирую папку: %s...\n\n", *targetDir)

	// Этап 1: Быстрый сбор файлов по размеру (делаем в одном потоке)
	filesBySize := make(map[int64][]string)
	scannedCount := 0

	err := filepath.WalkDir(*targetDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// Пропускаем папки к которым нет доступа
			return nil
		}

		// Пропускаем директории и символические ссылки, берем только обычные файлы
		if !d.Type().IsRegular() {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return nil
		}

		// Игнорируем пустые файлы (0 байт)
		if info.Size() == 0 {
			return nil
		}

		filesBySize[info.Size()] = append(filesBySize[info.Size()], path)
		scannedCount++

		if scannedCount%500 == 0 {
			fmt.Printf("\rНайдено файлов: %d...", scannedCount)
		}

		return nil
	})

	fmt.Printf("\rНайдено файлов: %d. Сканирование завершено.\n", scannedCount)
	if err != nil {
		fmt.Printf("Ошибка при обходе папок: %v\n", err)
		os.Exit(1)
	}

	// Считаем, сколько именно файлов имеют кандидатов на дубликаты
	var candidates []string
	for _, paths := range filesBySize {
		if len(paths) >= 2 {
			candidates = append(candidates, paths...)
		}
	}

	totalToHash := len(candidates)
	if totalToHash == 0 {
		fmt.Println("Файлов с одинаковым размером нет. Дубликаты не найдены!")
		return
	}
	fmt.Printf("Найдено потенциально одинаковых файлов: %d\n", totalToHash)
	fmt.Printf("Вычисляю хеши для %d кандидатов...\n", totalToHash)

	// Этап 2: Готовим каналы и запускаем пул воркеров для параллельного хеширования
	jobs := make(chan string, 100)        // Канал-очередь путей к файлам
	results := make(chan hashResult, 100) // Канал для готовых хешей

	// Узнаем количество логических ядер процессора
	numWorkers := runtime.NumCPU()
	var wg sync.WaitGroup

	// Запускаем воркеров (горутины)
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Воркер берет пути из канала jobs, пока тот не закроется
			for path := range jobs {
				if *verbose {
					fmt.Printf("[Читаю] %s\n", path)
				}
				hash, err := getFileHash(path)
				results <- hashResult{path: path, hash: hash, err: err}
			}
		}()
	}

	// Отдельная горутина отправляет задачи в канал jobs
	go func() {
		for _, path := range candidates {
			jobs <- path
		}
		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	//  Этап 3: Собираем результаты в основном потоке (безопасно для map!)

	duplicates := make(map[string][]string)
	processed := 0

	for res := range results {
		processed++

		if !*verbose {
			// \r возвращает курсор в начало строки, перезаписывая прогресс
			fmt.Printf("\rПрогресс: %d / %d файлов", processed, totalToHash)
		}

		if res.err != nil {
			fmt.Printf("\nНе удалось прочитать файл %s: %v\n", res.path, res.err)
			continue
		}

		duplicates[res.hash] = append(duplicates[res.hash], res.path)
	}

	fmt.Println("\n\n--- Результаты поиска ---")

	// 4. ВЫВОД: Печатаем найденные группы дубликатов
	foundCount := 0
	for hash, paths := range duplicates {
		if len(paths) > 1 {
			foundCount++
			fmt.Printf("Группа дубликатов #%d (SHA-256: %s...):\n", foundCount, hash[:12])

			for _, p := range paths {
				fmt.Printf("---> %s\n", p)
			}
			fmt.Println()
		}

	}
	if foundCount == 0 {
		fmt.Println("Дубликаты не найдены!")
	}
}

func getFileHash(filePath string) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	hasher := sha256.New()

	// io.Copy копирует данные порциями по 32 КБ — безопасно даже для фильмов по 50 ГБ
	if _, err := io.Copy(hasher, file); err != nil {
		return "", err
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}
