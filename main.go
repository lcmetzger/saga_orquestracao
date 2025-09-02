package main

import (
	"context"
	"fmt"
	"time"
)

type EstadoPedido int

// Definição dos estados possíveis do pedido
const (
	PedidoRecebido EstadoPedido = iota
	AutorizandoPagamento
	PagamentoAutorizado
	EmSeparacao
	PedidoDespachado
	PedidoEntregue
	PedidoCancelado
)

func (e EstadoPedido) String() string {
	return [...]string{
		"Pedido Recebido",
		"Autorizando Pagamento",
		"Pagamento Autorizado",
		"Em Separação",
		"Pedido Despachado",
		"Pedido Entregue",
		"Pedido Cancelado",
	}[e]
}

// Mapa de transições válidas entre estados
var transicoesValidas = map[EstadoPedido][]EstadoPedido{
	PedidoRecebido:       {AutorizandoPagamento, PedidoCancelado},
	AutorizandoPagamento: {PagamentoAutorizado, PedidoCancelado},
	PagamentoAutorizado:  {EmSeparacao, PedidoCancelado},
	EmSeparacao:          {PedidoDespachado, PedidoCancelado},
	PedidoDespachado:     {PedidoEntregue},
	PedidoEntregue:       {PedidoEntregue},
	PedidoCancelado:      {PedidoCancelado},
}

// Estrutura do pedido
type Pedido struct {
	Estado EstadoPedido
}

// Método para transicionar entre estados
func (p *Pedido) Transicionar(novoEstado EstadoPedido) error {
	fmt.Printf("Mudar estado de '%s' para '%s' \n", p.Estado, novoEstado)
	validos := transicoesValidas[p.Estado]
	for _, estado := range validos {
		if estado == novoEstado {
			p.Estado = novoEstado
			fmt.Print("Estado foi alterado\n\n")
			return nil
		}
	}
	return fmt.Errorf("transição inválida de %s para %s", p.Estado, novoEstado)
}

// Método específico para cancelar o pedido
func (p *Pedido) Cancelar() error {
	if p.Estado == PedidoDespachado || p.Estado == PedidoEntregue {
		return fmt.Errorf("não é possível cancelar um pedido já despachado ou entregue")
	}
	p.Estado = PedidoCancelado
	return nil
}

// Etapa representa uma etapa da saga com ação e compensação
type Etapa struct {
	Estado      EstadoPedido
	Acao        func(dados any) error
	Compensacao func(dados any) error
}

// Orquestrador gerencia a execução das etapas da saga
type Orquestrador struct {
	Etapas     []Etapa
	Timeout    time.Duration
	MaxRetries int
}

// Executar executa todas as etapas da saga em ordem
// Em caso de falha, executa as compensações em ordem reversa
func (o *Orquestrador) Executar(dados any) error {
	var executadas []Etapa

	for _, etapa := range o.Etapas {
		fmt.Printf("Executando etapa: %v\n", etapa.Estado)

		if err := etapa.Acao(dados); err != nil {
			fmt.Printf("Erro na etapa %v: %v\n", etapa.Estado, err)
			o.compensar(executadas, dados)
			return err
		}

		executadas = append(executadas, etapa)
	}

	fmt.Println("Saga concluída com sucesso!")
	return nil
}

// compensar executa as compensações das etapas já executadas em ordem reversa
func (o *Orquestrador) compensar(executadas []Etapa, dados any) {
	fmt.Println(">> Iniciando compensações...")
	for i := len(executadas) - 1; i >= 0; i-- {
		etapa := executadas[i]
		if etapa.Compensacao != nil {
			fmt.Printf(">> Compensando etapa: %v\n", etapa.Estado)
			if err := etapa.Compensacao(dados); err != nil {
				fmt.Printf("Falha na compensação da etapa %v: %v\n", etapa.Estado, err)

				// Estratégia: registrar em log persistente ou fila de mensagens
				registrarCompensacaoPendente(etapa.Estado, err)

				// Podemos decidir: seguir tentando compensar as demais etapas
				// ou interromper aqui. Depende da criticidade do processo.
			}
		}
	}
	fmt.Println(">> Compensações concluídas")
}

func registrarCompensacaoPendente(estado EstadoPedido, err error) {
	// Exemplo simples: logar, mas poderia gravar em DB ou Kafka
	fmt.Printf("Compensação pendente registrada para estado %v. Erro: %v\n", estado, err)
}

// === MELHORIAS PARA PRODUÇÃO ===

// ExecutarComTimeout executa a saga com timeout e retry
func (o *Orquestrador) ExecutarComTimeout(ctx context.Context, dados any) error {
	// Se timeout não foi definido, usar um padrão
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Second
	}
	// Se MaxRetries não foi definido, usar um padrão
	if o.MaxRetries == 0 {
		o.MaxRetries = 1
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()

	var executadas []Etapa

	for _, etapa := range o.Etapas {
		select {
		case <-ctxTimeout.Done():
			fmt.Println("Timeout na saga. Iniciando compensações...")
			o.compensar(executadas, dados)
			return fmt.Errorf("saga interrompida por timeout")
		default:
			if err := o.executarComRetry(etapa, dados); err != nil {
				o.compensar(executadas, dados)
				return err
			}
			executadas = append(executadas, etapa)
		}
	}

	fmt.Println("Saga concluída com sucesso!")
	return nil
}

// executarComRetry executa uma etapa com retry
func (o *Orquestrador) executarComRetry(etapa Etapa, dados any) error {
	for tentativa := 1; tentativa <= o.MaxRetries; tentativa++ {
		if o.MaxRetries > 1 {
			fmt.Printf("Executando etapa: %v (tentativa %d/%d)\n", etapa.Estado, tentativa, o.MaxRetries)
		} else {
			fmt.Printf("Executando etapa: %v\n", etapa.Estado)
		}

		if err := etapa.Acao(dados); err != nil {
			if tentativa == o.MaxRetries {
				return fmt.Errorf("falha após %d tentativas: %w", o.MaxRetries, err)
			}
			fmt.Printf("Tentativa %d falhou: %v. Tentando novamente...\n", tentativa, err)
			time.Sleep(time.Duration(tentativa) * time.Second) // Backoff exponencial
			continue
		}
		return nil
	}
	return fmt.Errorf("todas as tentativas falharam")
}

// EstadoSaga para persistência de estado
type EstadoSaga struct {
	ID               string
	EstadoAtual      EstadoPedido
	EtapasExecutadas []EstadoPedido
	Status           string // "executando", "compensando", "completa", "falhou"
	Timestamp        time.Time
}

// Simulador de banco de dados em memória para o exemplo
var bancoDados = make(map[string]EstadoSaga)

// salvarEstado salva o estado da saga
func (o *Orquestrador) salvarEstado(saga EstadoSaga) error {
	saga.Timestamp = time.Now()
	bancoDados[saga.ID] = saga
	fmt.Printf("✓ Estado da saga %s salvo: %s\n", saga.ID, saga.Status)
	return nil
}

// carregarEstado carrega o estado da saga
func (o *Orquestrador) carregarEstado(sagaID string) (*EstadoSaga, error) {
	if saga, existe := bancoDados[sagaID]; existe {
		fmt.Printf("✓ Estado da saga %s carregado: %s\n", sagaID, saga.Status)
		return &saga, nil
	}
	return nil, fmt.Errorf("saga %s não encontrada", sagaID)
}

// ExecutarComPersistencia executa a saga com persistência de estado
func (o *Orquestrador) ExecutarComPersistencia(ctx context.Context, sagaID string, dados any) error {
	// Criar ou carregar estado da saga
	estadoSaga := EstadoSaga{
		ID:               sagaID,
		EstadoAtual:      PedidoRecebido,
		EtapasExecutadas: []EstadoPedido{},
		Status:           "executando",
	}

	// Tentar carregar estado existente
	if sagaExistente, err := o.carregarEstado(sagaID); err == nil {
		estadoSaga = *sagaExistente
		fmt.Printf("Retomando saga %s a partir do estado: %s\n", sagaID, estadoSaga.EstadoAtual)
	}

	// Salvar estado inicial
	if err := o.salvarEstado(estadoSaga); err != nil {
		return fmt.Errorf("falha ao salvar estado inicial: %w", err)
	}

	// Determinar a partir de qual etapa continuar
	indiceInicio := len(estadoSaga.EtapasExecutadas)

	for i := indiceInicio; i < len(o.Etapas); i++ {
		etapa := o.Etapas[i]

		// Atualizar estado antes de executar
		estadoSaga.EstadoAtual = etapa.Estado
		estadoSaga.Status = "executando"
		if err := o.salvarEstado(estadoSaga); err != nil {
			return fmt.Errorf("falha ao salvar estado: %w", err)
		}

		fmt.Printf("Executando etapa: %v\n", etapa.Estado)

		if err := etapa.Acao(dados); err != nil {
			fmt.Printf("Erro na etapa %v: %v\n", etapa.Estado, err)

			// Marcar como compensando
			estadoSaga.Status = "compensando"
			if err := o.salvarEstado(estadoSaga); err != nil {
				fmt.Printf("Falha ao salvar estado de compensação: %v\n", err)
			}

			o.compensarComPersistencia(estadoSaga.EtapasExecutadas, dados, sagaID)

			// Marcar como falhou
			estadoSaga.Status = "falhou"
			o.salvarEstado(estadoSaga)

			return err
		}

		// Adicionar etapa às executadas
		estadoSaga.EtapasExecutadas = append(estadoSaga.EtapasExecutadas, etapa.Estado)
		if err := o.salvarEstado(estadoSaga); err != nil {
			return fmt.Errorf("falha ao salvar progresso: %w", err)
		}
	}

	// Marcar como completa
	estadoSaga.Status = "completa"
	if err := o.salvarEstado(estadoSaga); err != nil {
		return fmt.Errorf("falha ao salvar estado final: %w", err)
	}

	fmt.Println("Saga concluída com sucesso!")
	return nil
}

// compensarComPersistencia executa compensações com persistência
func (o *Orquestrador) compensarComPersistencia(etapasExecutadas []EstadoPedido, dados any, sagaID string) {
	fmt.Println(">> Iniciando compensações...")

	for i := len(etapasExecutadas) - 1; i >= 0; i-- {
		estadoEtapa := etapasExecutadas[i]

		// Encontrar a etapa correspondente
		var etapa *Etapa
		for _, e := range o.Etapas {
			if e.Estado == estadoEtapa {
				etapa = &e
				break
			}
		}

		if etapa != nil && etapa.Compensacao != nil {
			fmt.Printf(">> Compensando etapa: %v\n", etapa.Estado)
			if err := etapa.Compensacao(dados); err != nil {
				fmt.Printf("Falha na compensação da etapa %v: %v\n", etapa.Estado, err)
				registrarCompensacaoPendente(etapa.Estado, err)
			}

			// Atualizar estado da saga
			if estadoSaga, err := o.carregarEstado(sagaID); err == nil {
				estadoSaga.Status = fmt.Sprintf("compensando etapa %s", etapa.Estado)
				o.salvarEstado(*estadoSaga)
			}
		}
	}
	fmt.Println(">> Compensações concluídas")
}

// Demonstração de saga com sucesso
func demonstrarSagaComSucesso() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM SUCESSO ===")
	fmt.Println("------------------------------------")
	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond) // Simula processamento
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
			{
				Estado: PedidoDespachado,
				Acao: func(dados any) error {
					fmt.Println("  >> Despachando pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: nil, // Depois de despachado, não há compensação automática
			},
		},
	}

	err := orquestrador.Executar(nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de saga com falha
func demonstrarSagaComFalha() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM FALHA ===")
	fmt.Println("------------------------------------")

	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					time.Sleep(100 * time.Millisecond)
					return fmt.Errorf("cartão sem limite") // Força erro
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
		},
	}

	err := orquestrador.Executar(nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de saga com falha na compensação
func demonstrarSagaComFalhaCompensacao() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM FALHA NA COMPENSAÇÃO ===")
	fmt.Println("----------------------------------------------------")

	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return fmt.Errorf("conexão perdida") // Simula falha na compensação
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					time.Sleep(100 * time.Millisecond)
					return fmt.Errorf("produto fora de estoque") // Força erro na terceira etapa
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
		},
	}

	err := orquestrador.Executar(nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de Orquestrador com timeout
func demonstrarSagaComTimeout() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM TIMEOUT ===")
	fmt.Println("------------------------------------------")

	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					time.Sleep(3 * time.Second) // Simula operação lenta que causará timeout
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
		},
		Timeout:    2 * time.Second, // Timeout menor que a operação
		MaxRetries: 2,
	}

	ctx := context.Background()
	err := orquestrador.ExecutarComTimeout(ctx, nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de Orquestrador com retry
func demonstrarSagaComRetry() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM RETRY ===")
	fmt.Println("--------------------------------------")

	tentativasAutorizacao := 0
	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Tentando autorizar pagamento...")
					tentativasAutorizacao++
					if tentativasAutorizacao < 3 { // Falha nas primeiras 2 tentativas
						return fmt.Errorf("serviço de pagamento temporariamente indisponível")
					}
					fmt.Println("  >> Pagamento autorizado com sucesso!")
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
		},
		Timeout:    10 * time.Second,
		MaxRetries: 3,
	}

	ctx := context.Background()
	err := orquestrador.ExecutarComTimeout(ctx, nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de saga com persistência - execução normal
func demonstrarSagaComPersistencia() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM PERSISTÊNCIA ===")
	fmt.Println("--------------------------------------------")

	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
		},
	}

	ctx := context.Background()
	err := orquestrador.ExecutarComPersistencia(ctx, "saga-001", nil)
	if err != nil {
		fmt.Println("Saga terminou com erro:", err)
	}
	fmt.Println()
}

// Demonstração de saga com falha e recuperação
func demonstrarSagaComFalhaERecuperacao() {
	fmt.Println("=== DEMONSTRAÇÃO: SAGA COM FALHA E RECUPERAÇÃO ===")
	fmt.Println("---------------------------------------------------")

	tentativasPagamento := 0
	orquestrador := Orquestrador{
		Etapas: []Etapa{
			{
				Estado: PedidoRecebido,
				Acao: func(dados any) error {
					fmt.Println("  >> Recebendo pedido...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando pedido...")
					return nil
				},
			},
			{
				Estado: AutorizandoPagamento,
				Acao: func(dados any) error {
					fmt.Println("  >> Autorizando pagamento...")
					tentativasPagamento++
					if tentativasPagamento == 1 {
						return fmt.Errorf("falha temporária no serviço de pagamento")
					}
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Cancelando autorização de pagamento...")
					return nil
				},
			},
			{
				Estado: EmSeparacao,
				Acao: func(dados any) error {
					fmt.Println("  >> Separando produtos...")
					time.Sleep(100 * time.Millisecond)
					return nil
				},
				Compensacao: func(dados any) error {
					fmt.Println("  >> Devolvendo produtos ao estoque...")
					return nil
				},
			},
		},
	}

	ctx := context.Background()

	fmt.Println("--- Primeira execução (com falha) ---")
	err := orquestrador.ExecutarComPersistencia(ctx, "saga-002", nil)
	if err != nil {
		fmt.Println("Primeira execução falhou:", err)
	}

	fmt.Println("\n--- Segunda execução (recuperação) ---")
	err = orquestrador.ExecutarComPersistencia(ctx, "saga-002", nil)
	if err != nil {
		fmt.Println("Segunda execução falhou:", err)
	}

	fmt.Println()
}

// Função para listar sagas salvas
func listarSagasSalvas() {
	fmt.Println("=== SAGAS SALVAS NO BANCO DE DADOS ===")
	fmt.Println("---------------------------------------")

	if len(bancoDados) == 0 {
		fmt.Println("Nenhuma saga encontrada no banco de dados.")
		return
	}

	for id, saga := range bancoDados {
		fmt.Printf("ID: %s\n", id)
		fmt.Printf("  Status: %s\n", saga.Status)
		fmt.Printf("  Estado Atual: %s\n", saga.EstadoAtual)
		fmt.Printf("  Etapas Executadas: %d\n", len(saga.EtapasExecutadas))
		fmt.Printf("  Timestamp: %s\n", saga.Timestamp.Format("15:04:05"))
		fmt.Println()
	}
}

func main() {
	fmt.Println("ORQUESTRAÇÃO DE SAGAS COM MÁQUINA DE ESTADOS EM GO")
	fmt.Println("==================================================")
	fmt.Println()

	// Demonstrações básicas
	demonstrarSagaComSucesso()
	demonstrarSagaComFalha()
	demonstrarSagaComFalhaCompensacao()

	// Demonstrações das melhorias para produção
	demonstrarSagaComTimeout()
	demonstrarSagaComRetry()

	// Demonstrações com persistência de estado
	demonstrarSagaComPersistencia()
	demonstrarSagaComFalhaERecuperacao()

	// Mostrar estado final das sagas
	listarSagasSalvas()
}
