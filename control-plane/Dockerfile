FROM node:24-alpine
WORKDIR /app/control-plane
COPY control-plane/package.json control-plane/package-lock.json ./
RUN npm ci --omit=dev
COPY control-plane/src ./src
COPY control-plane/migrations ./migrations
COPY dashboard ../dashboard
USER node
EXPOSE 7070
CMD ["node", "src/main.ts"]
