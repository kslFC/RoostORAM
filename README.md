## Requirements

- OpenJDK 17
- A POSIX-compatible shell
- Client and server hosts that can communicate over TCP port `12339`

The Guava runtime JAR used by the project is included in `bin/lib`.

## Word2Vec Model

A pretrained Word2Vec model in binary format is required to generate vector blocks from text using `Word2VecSentenceToBin`. The model used by this project is `GoogleNews-vectors-negative300.bin`.

The model is not included in this repository. Obtain it separately and pass its path using the `--model` option. The local model can be placed in `models/`, which is excluded from Git.

