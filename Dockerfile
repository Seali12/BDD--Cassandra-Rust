FROM rust:latest

WORKDIR /app

COPY . .

RUN cargo build --release

WORKDIR /app/node

ENV BASE_IP_ADDRESS=node