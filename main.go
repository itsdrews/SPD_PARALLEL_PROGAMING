// Alunos: Julio Cleiton Seabra Mendes & Victor Andrews Viana Rodrigues
/*
Inspirações para o código : 
- MapReduce (Google) implementado de maneira simplificada para processar grande volumes de dados.
- Concurrency in Go (Katherine Cox-Buday) que detalha o padrão Fan-out/Fan-in utilizado ao "espalhar" (Fan-out) as goroutines e "afunilar" ("Fan-in") nos canais.
- Documentação Oficial da GoLang. "Do not communicate by sharing memory; instead, share memory by communicating." (Não comunique compartilhando memória; em vez disso, compartilhe memória se comunicando).



*/
package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"time"
)

// ----------------------------------------------------------------------------
// FUNÇÕES AUXILIARES
// ----------------------------------------------------------------------------

// fill_vector preenche o slice com números aleatórios entre 0 e 100.
func fill_vector(v []int) {
	for i := range v {
		v[i] = rand.Intn(101)
	}
}

// somar_parcial é a função trabalhadora (worker) para as versões paralelas.
// Ela soma um pedaço do vetor e envia o resultado para um canal.
func somar_parcial(sub_v []int, canal chan int) {
	soma := 0
	for _, valor := range sub_v {
		soma += valor
	}
	canal <- soma // Envia a soma parcial para o canal (bloqueia até que alguém leia)
}

// ----------------------------------------------------------------------------
// VERSÕES DE EXECUÇÃO
// ----------------------------------------------------------------------------

// no_parallel executa a soma de forma estritamente sequencial, em uma única thread.
func no_parallel(v []int) {
	fmt.Println(">>> Executando: MODO SEQUENCIAL")
	inicio := time.Now()

	soma_total := 0
	for _, valor := range v {
		soma_total += valor
	}

	duracao := time.Since(inicio)
	fmt.Printf("Soma: %d | Tempo: %v\n\n", soma_total, duracao)
}

// with_half_parallel divide o trabalho entre metade dos núcleos lógicos disponíveis.
func with_half_parallel(v []int) {
	num_cores := runtime.NumCPU() / 2
	if num_cores < 1 {
		num_cores = 1
	}
	executar_paralelo(v, num_cores, "MODO PARALELO (METADE DOS NÚCLEOS)")
}

// with_full_parallel divide o trabalho entre todos os núcleos lógicos disponíveis.
func with_full_parallel(v []int) {
	num_cores := runtime.NumCPU()
	executar_paralelo(v, num_cores, "MODO PARALELO (TODOS OS NÚCLEOS)")
}

// executar_paralelo contém a lógica genérica para disparar goroutines e coletar resultados.
func executar_paralelo(v []int, num_partes int, rotulo string) {
	fmt.Printf(">>> Executando: %s [%d núcleos]\n", rotulo, num_partes)
	inicio := time.Now()

	// Canal para comunicação entre as goroutines e a main
	canal := make(chan int)
	tamanho_parte := len(v) / num_partes

	// FASE 1: DIVISÃO (Fork)
	// Disparando uma goroutine para cada fatia do vetor
	for i := 0; i < num_partes; i++ {
		inicio_idx := i * tamanho_parte
		fim_idx := inicio_idx + tamanho_parte

		// Garante que o último núcleo pegue o resto da divisão do vetor
		if i == num_partes-1 {
			fim_idx = len(v)
		}

		// Chamada explícita de paralelismo (Goroutine)
		go somar_parcial(v[inicio_idx:fim_idx], canal)
	}

	// FASE 2: COMBINAÇÃO (Join/Redução)
	soma_total := 0
	for i := 0; i < num_partes; i++ {
		// Recebe cada resultado parcial assim que ficar pronto
		soma_total += <-canal 
	}

	duracao := time.Since(inicio)
	fmt.Printf("Soma: %d | Tempo: %v\n\n", soma_total, duracao)
}

// ----------------------------------------------------------------------------
// MAIN
// ----------------------------------------------------------------------------

func main() {
	// 1. Configurações iniciais de hardware
	num_total_cpus := runtime.NumCPU()
	fmt.Printf("Hardware: %d núcleos detectados.\n", num_total_cpus)
	fmt.Println("--------------------------------------------------")

	// 2. Criar e preencher o vetor (Usando 100 milhões para notar diferença de tempo)
	tamanho := 100_000_000
	vetor := make([]int, tamanho)
	
	fmt.Printf("Gerando vetor de %d elementos (0 a 100)...\n\n", tamanho)
	fill_vector(vetor)

	// 3. Comparação das três abordagens
	no_parallel(vetor)
	with_half_parallel(vetor)
	with_full_parallel(vetor)
}