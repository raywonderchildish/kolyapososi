FROM node:20-bullseye-slim

WORKDIR /usr/src/app

COPY package*.json tsconfig.json ./
RUN npm ci

COPY src ./src

CMD ["npm", "run", "start:sync"]
