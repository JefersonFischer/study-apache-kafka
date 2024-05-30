# Estudo do Apache Kafka


## Instalação e execução via terminal
Nesta seção iremos ver como baixar e rodar o Apache Kafka utilizando comandos via terminal, não será detalhado todos os comandos apenas demonstrado como rodar e quais componentes precisamos para rodar um primeiro exemplo.

### Download

Primeiramente iremos baixar os arquivo binários das urls abaixo:

- [Apache Kafka](https://kafka.apache.org/downloads)
- [Apache Zookeeper](https://zookeeper.apache.org/releases.html#download)

Após o download dos arquivos .tzg podemos descompactar na pasta desejada, ressaltando que o local do arquivo não deve conter espaços no path. (Ex.: `./apache kafka`).

### Executando

Já dentro da pasta onde descopactamos o Kafka e o Zookeeper podemos executar as aplicações mais precisamente na ordem abaixo:

- Zookeeper
- Kafka

Se tentarmos executar primeiro o Kafka iremos ter diversos erros e a aplicação irá se desligar, pois necessita que o Zookeeper estaja rodando.

### Zookeeper

```bash
bin/zookeeper-server-start.sh config/zookeeper.properties
```

Este comando fará o Zookeeper rodar na porta 2181.

Podemos mudar as configurações do Zookeeper através da edição do arquivo `config/zookeeper.properties`.

### Kafka

```bash
bin/kafka-server-start.sh config/server.properties
```

Este comando fará o Kafka rodar na porta 9092.

Podemos mudar as configurações do Kafka através da edição do arquivo `config/server.properties`.

### Criar um tópico

iremos criar um tópico via terminal como exemplo:

```bash
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 \
--partitions 1 --topic NOVO_PRODUTO
```

ponto importante é que para a criação dos tópicos podemos utilizar `.`  ou `_`  como separadores porém devemos escolher usar um ou outro não devemos usar ambos, pois pode gerar colisão entre os tópicos.

### Listar um tópico

```bash
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Produtor

```bash
bin/kafka-console-producer.sh --broker-list localhost:9092 --topic NOVO_PRODUTO
```

Esse comando irá abrir uma um console, onde cada linha executado no console é uma mensagem,

```bash
>produto1,camiseta
>produto2,bermuda
```

### Consumidor

```bash
bin/kafka-console-consumer.sh --broker-list localhost:9092 --topic NOVO_PRODUTO \
--from-beginning
```

executando o comando sem adicionar `--from-beginning` iremos pegar apenas mensagens novas, adicionando este comando iremos pegar todas as mensagens que estão no tópico.

Cada vezes que executamos este comando criamos um novo consumidor.

### Observações

Importante salientar que para computadores que utilizam sistema Windows e WSL2 é necessário ajustar nos arquivos de configuração do Kafka `server.properties` o endereço IP do WIN, pois caso esteja rodando o Kafka via WSL2 o IP do WIn não será o mesmo do WSL2. Conforme exemplo abaixo:

```
listeners=PLAINTEXT://:9092
advertised.listeners=PLAINTEXT://172.22.140.198:9092
```

onde o IP `172.22.140.198` foi obtido através do comando: