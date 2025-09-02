# Garantindo Consistência em Sistemas Distribuídos: Saga Pattern + Máquina de Estados em Go

## Introdução

Em sistemas distribuídos modernos, uma das maiores complexidades é gerenciar **transações que envolvem múltiplos serviços**. Imagine um e-commerce onde um pedido precisa:

- Validar o estoque
- Processar o pagamento  
- Reservar produtos
- Agendar a entrega
- Enviar notificações

Se qualquer uma dessas etapas falhar, **como garantir que o sistema volte a um estado consistente?** Como desfazer as operações já realizadas?

É aqui que entram as **Sagas** - um padrão fundamental para orquestrar transações distribuídas, garantindo consistência eventual e permitindo **compensações automáticas** quando algo dá errado.

No [artigo anterior](https://medium.com/@luizcarlosmetzger/como-modelar-estados-com-go-de-forma-segura-e-escal%C3%A1vel-a50cae4b7332), foi apresentado como implementar uma **máquina de estados** em Go de forma tipada e escalável, utilizando `iota` para representar os estados possíveis. Definimos os estados de um pedido assim:

```go
type EstadoPedido int

const (
    PedidoRecebido EstadoPedido = iota
    AutorizandoPagamento
    PagamentoAutorizado
    EmSeparacao
    PedidoDespachado
    PedidoEntregue
    PedidoCancelado
)
```

Cada valor de `EstadoPedido` é controlado pelo compilador, garantindo segurança de tipos e evitando erros de digitação.

Agora será evoluído esse conceito para aplicar o **padrão Saga** através de **orquestração centralizada**. Vale mencionar que existe também a abordagem de **coreografia**, onde cada serviço reage a eventos de forma descentralizada, mas neste artigo será focado na orquestração por oferecer maior controle e visibilidade do fluxo.

---

## Introduzindo a Saga

Uma **Saga** representa um fluxo composto por **várias etapas (steps)**.
Cada etapa possui:

- **Ação principal** (o que deve ser feito).
- **Compensação** (como desfazer em caso de erro).

Exemplo do fluxo de um pedido:

1. Receber pedido
2. Autorizar pagamento
3. Separar produtos
4. Despachar pedido
5. Entregar pedido

Se falhar no passo 3, o sistema deve compensar os anteriores:
- Cancelar autorização de pagamento
- Cancelar o pedido

---

## Modelando Etapas da Saga

Será criada uma estrutura para representar cada etapa:

```go
type Etapa struct {
    Estado       EstadoPedido
    Acao         func(dados any) error
    Compensacao  func(dados any) error
}
```

Cada `Etapa` sabe **qual estado representa**, **como executar a ação** e **como compensar** caso seja necessário.

---

## Implementando o Orquestrador

O **orquestrador da saga** é responsável por:

1. Executar as etapas em ordem.
2. Interromper em caso de erro.
3. Executar compensações em ordem reversa.

```go
type Orquestrador struct {
    Etapas []Etapa
}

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

func (o *Orquestrador) compensar(executadas []Etapa, dados any) {
    fmt.Println(">> Iniciando compensações...")
    for i := len(executadas) - 1; i >= 0; i-- {
        etapa := executadas[i]
        if etapa.Compensacao != nil {
            fmt.Printf(">> Compensando etapa: %v\n", etapa.Estado)
            if err := etapa.Compensacao(dados); err != nil {
                fmt.Printf("Erro na compensação da etapa %v: %v\n", etapa.Estado, err)
                // Em produção, aqui poderíamos enviar para DLQ ou logar em persistência
            }
        }
    }
    fmt.Println(">> Compensações concluídas")
}
```

---

## Exemplo de Uso

### Exemplo de Saga com Sucesso

Primeiro, vejamos como fica a execução quando todas as etapas são bem-sucedidas:

```bash
=== DEMONSTRAÇÃO: SAGA COM SUCESSO ===
------------------------------------
Executando etapa: Pedido Recebido
  >> Recebendo pedido...
Executando etapa: Autorizando Pagamento
  >> Autorizando pagamento...
Executando etapa: Em Separação
  >> Separando produtos...
Executando etapa: Pedido Despachado
  >> Despachando pedido...
Saga concluída com sucesso!
```

Note como, no caso de sucesso, não há necessidade de compensações e o fluxo segue normalmente até o final.

### Exemplo de Saga com Falha

Para contrastar com o exemplo anterior, vejamos agora um fluxo com falha simulada na autorização de pagamento:

```go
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
```

Saída:

```bash
=== DEMONSTRAÇÃO: SAGA COM FALHA ===
------------------------------------
Executando etapa: Pedido Recebido
  >> Recebendo pedido...
Executando etapa: Autorizando Pagamento
  >> Autorizando pagamento...
Erro na etapa Autorizando Pagamento: cartão sem limite
>> Iniciando compensações...
>> Compensando etapa: Pedido Recebido
  >> Cancelando pedido...
>> Compensações concluídas
Saga terminou com erro: cartão sem limite
```

Observe como, quando uma etapa falha, o sistema automaticamente executa as compensações das etapas já realizadas em ordem reversa, garantindo que o sistema retorne a um estado consistente.

---

## Tratando falhas durante a compensação

Nos exemplos anteriores, assumimos que as compensações sempre funcionariam. Mas, no mundo real, **compensar também pode falhar**.

Exemplo:
- Tentamos estornar um pagamento no banco.
- A API do banco está fora do ar.
- Ficamos com o pedido **inconsistente**: estoque liberado, pedido cancelado, mas pagamento ainda ativo.

### Estratégias comuns
1. **Re-tentativas automáticas** – Tentar novamente após um tempo.
2. **Dead Letter Queue (DLQ)** – Registrar a falha em uma fila para ser reprocessada depois.
3. **Marcação como inconsistente** – Registrar no banco que a saga terminou em "estado parcial", exigindo ação manual.

### Implementação em Go

Será modificado o `compensar` do `Orquestrador` para lidar com falhas:

```go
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
```

### Saída simulada

Se a compensação falhar:

```bash
>> Iniciando compensações...
>> Compensando etapa: Pedido Recebido
>> Cancelando pedido...
Falha na compensação da etapa Pedido Recebido: conexão perdida
Compensação pendente registrada para estado Pedido Recebido. Erro: conexão perdida
>> Compensações concluídas
```

---

## Melhorias para Produção

A implementação básica apresentada é suficiente para entender o conceito de Saga, mas em ambientes de produção, algumas melhorias são essenciais:

### 1. Timeouts e Re-tentativas

```go
import (
    "context"
    "time"
)

type OrquestradorRobust struct {
    Etapas     []Etapa
    Timeout    time.Duration
    MaxRetries int
}

func (o *OrquestradorRobust) ExecutarComTimeout(ctx context.Context, dados any) error {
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
    
    return nil
}

func (o *OrquestradorRobust) executarComRetry(etapa Etapa, dados any) error {
    for tentativa := 1; tentativa <= o.MaxRetries; tentativa++ {
        if err := etapa.Acao(dados); err != nil {
            if tentativa == o.MaxRetries {
                return fmt.Errorf("falha após %d tentativas: %w", o.MaxRetries, err)
            }
            time.Sleep(time.Duration(tentativa) * time.Second) // Backoff
            continue
        }
        return nil
    }
    return fmt.Errorf("todas as tentativas falharam")
}
```

### 2. Persistência de Estado

Para scenarios críticos, é importante persistir o estado da saga:

```go
type EstadoSaga struct {
    ID               string
    EstadoAtual      EstadoPedido
    EtapasExecutadas []EstadoPedido
    Status           string // "executando", "compensando", "completa", "falhou"
}

func (o *OrquestradorRobust) salvarEstado(saga EstadoSaga) error {
    // Persistir no banco de dados, Redis, etc.
    fmt.Printf("Estado da saga %s salvo\n", saga.ID)
    return nil
}
```

### 3. Considerações importantes para Produção

- **Idempotência**: Ações e compensações devem ser idempotentes
- **Monitoramento**: Logs estruturados e métricas
- **Dead Letter Queue**: Para compensações que falham repetidamente
- **Circuit Breaker**: Para evitar cascata de falhas
- **Observabilidade**: Tracing distribuído para acompanhar o fluxo

---

## Conclusão

Combinando **máquina de estados tipada com `iota`** e **orquestração de Sagas**, é possível:

- **Modelar processos distribuídos** de forma clara e tipada  
- **Garantir compensações automáticas** em caso de falha  
- **Tratar falhas nas compensações** com estratégias robustas  
- **Implementar tolerância a falhas** com timeouts e re-tentativas  

### O que foi implementado neste artigo:

1. **Máquina de Estados Tipada**: Usando `iota` para garantir segurança de tipos
2. **Padrão Saga Básico**: Com orquestrador, etapas e compensações
3. **Tratamento de Falhas**: Compensações automáticas em ordem reversa
4. **Melhorias para Produção**: Timeouts, retry e persistência de estado

### Próximos Passos

Para levar este conceito para produção, considere implementar:

- **Persistência robusta** do estado da saga
- **Monitoramento e alertas** para falhas
- **Testes de compensação** para garantir idempotência
- **Observabilidade** com tracing distribuído

Este padrão é fundamental para sistemas de **e-commerce, pagamentos, logística e bancos**, onde a consistência eventual é aceitável, mas a capacidade de compensar erros é essencial.


## Referências

- **Github com os fontes deste artigo** - [https://github.com/lcmetzger/saga_orquestracao](https://github.com/lcmetzger/saga_orquestracao)
- **Como modelar estados com Go de forma segura e escalável** - [https://medium.com/@luizcarlosmetzger/como-modelar-estados-com-go-de-forma-segura-e-escal%C3%A1vel-a50cae4b7332](https://medium.com/@luizcarlosmetzger/como-modelar-estados-com-go-de-forma-segura-e-escal%C3%A1vel-a50cae4b7332) - Artigo anterior sobre máquinas de estados tipadas
- **Sagas Pattern** - [https://microservices.io/patterns/data/saga.html](https://microservices.io/patterns/data/saga.html) - Documentação completa sobre o padrão Saga
