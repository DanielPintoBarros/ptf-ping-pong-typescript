# pong-web

Front end for the **pong** service (Angular 22, zoneless, signals): lists the pongs created from Kafka and lets you validate them.

```bash
npm install
npm start                    # http://localhost:4200, proxies /api → http://localhost:3001
npm test -- --watch=false
npm run build
```

Project overview, architecture and how to run everything: [root README](../../README.md).
