import { loadConfig } from "../../shared/config.js";
import { createService } from "../../shared/service.js";
import { makePaymentsService } from "./service.js";

const config = loadConfig();
const service = await createService(makePaymentsService(), config);
service.start();
await service.app.listen({ port: config.PORT, host: "0.0.0.0" });
service.ctx.log.info({ port: config.PORT }, "payments service started");

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    service.ctx.log.info("shutting down");
    await service.stop();
    process.exit(0);
  });
}
