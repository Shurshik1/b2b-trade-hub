import { Worker } from 'bullmq';
import IORedis from 'ioredis';

// Воркер тоже должен уметь общаться с Redis
const redisConnection = new IORedis('redis://localhost:6379', { maxRetriesPerRequest: null });

console.log("👷 Воркер успешно запущен и ждет тяжелых задач...");

// Создаем обработчик, который постоянно слушает очередь 'document-queue'
const worker = new Worker('document-queue', async (job) => {
  console.log(`\n[ВОРКЕР] 📥 Взял в работу задачу #${job.id}`);
  console.log(`[ВОРКЕР] ⚙️ Начинаю генерацию PDF для товара: "${job.data.name}"...`);

  // Симулируем ОЧЕНЬ тяжелую работу (математика, рендер PDF, отправка email).
  // Искусственно задерживаем выполнение на 5 секунд.
  await new Promise(resolve => setTimeout(resolve, 5000));

  console.log(`[ВОРКЕР] ✅ Успех! PDF для "${job.data.name}" сгенерирован и отправлен клиентам!`);
}, { connection: redisConnection });

// Ловим ошибки, если что-то пойдет не так
worker.on('failed', (job, err) => {
  console.error(`[ВОРКЕР] ❌ Ошибка в задаче ${job?.id}: ${err.message}`);
});