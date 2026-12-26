FROM node:24-alpine
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts && npm cache clean --force
COPY src ./src
USER node
ENV NODE_ENV=production
EXPOSE 8080
# The heap flags keep the process near 100 MB (docs/load-test.md). Node runs the TypeScript as it is.
CMD ["node", "--max-semi-space-size=1", "--max-old-space-size=64", "src/main.ts"]
