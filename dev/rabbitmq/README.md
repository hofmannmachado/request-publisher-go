# Getting Started

### Build image

```bash
podman build -t rabbitmq .
```

### Start container

```bash
podman run -d -p 5672:5672 -p 15672:15672 --name rabbitmq rabbitmq 
```