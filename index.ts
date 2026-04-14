import 'dotenv/config';
import express, { Request, Response } from 'express';
import cors from 'cors';
import { PrismaClient } from '@prisma/client';
import { PrismaPg } from '@prisma/adapter-pg';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import { createServer } from 'http';
import { Server } from 'socket.io';

const app = express();
const databaseUrl = process.env.DATABASE_URL;
// Подключаемся к Redis (брокеру сообщений)
// maxRetriesPerRequest: null - обязательное требование BullMQ
const redisConnection = new IORedis(process.env.REDIS_URL || 'redis://localhost:6379', { 
  maxRetriesPerRequest: null 
});
// Создаем "корзину" для задач
const documentQueue = new Queue('document-queue', { connection: redisConnection });
const httpServer = createServer(app); // Оборачиваем Express в стандартный HTTP-сервер Node.js
const io = new Server(httpServer, {
  cors: { origin: "*" } // Разрешаем подключаться любому фронтенду
});

if (!databaseUrl) {
  throw new Error('DATABASE_URL is not set. Create .env with a PostgreSQL connection string.');
}

const adapter = new PrismaPg({ connectionString: databaseUrl });
const prisma = new PrismaClient({ adapter });
const PORT = 5000;

// Мідлвари
app.use(cors());
app.use(express.json());

// Когда кто-то заходит на сайт (открывает вкладку)
io.on('connection', (socket) => {
  console.log(`🟢 Подключился новый менеджер: ${socket.id}`);

  socket.on('disconnect', () => {
    console.log(`🔴 Менеджер отключился: ${socket.id}`);
  });
});

// --- МАРШРУТИ ---

// Отримати список всіх товарів
app.get('/api/products', async (req: Request, res: Response) => {
  try {
    const products = await prisma.product.findMany(); 
    res.json(products);
  } catch (error) {
    console.error("Помилка при пошуку товарів:", error);
    res.status(500).json({ error: "Внутрішня помилка сервера" });
  }
});

// --- СТВОРЕННЯ НОВОГО ТОВАРУ (POST) ---
app.post('/api/products', async (req: Request, res: Response): Promise<any> => {
  try {
    // 1. Достаем данные из тела запроса
    const { name, sku, price, stock } = req.body;

    // 2. Базовая валидация: проверяем, все ли обязательные поля на месте
    if (!name || !sku || !price) {
      return res.status(400).json({ error: "Пожалуйста, заполните name, sku и price" });
    }

    // 3. Сохраняем в базу данных через Prisma
    const newProduct = await prisma.product.create({
      data: {
        name,
        sku,
        price,
        stock: stock || 0 // Если количество не передали, ставим 0
      }
    });

    // Отправляем тяжелую задачу в фоновую очередь (мы не пишем await перед отправкой, 
// потому что не хотим ждать, пока задача ВЫПОЛНИТСЯ, мы просто кидаем её в очередь)
await documentQueue.add('generate-pdf', {
  productId: newProduct.id,
  name: newProduct.name
});
// Мгновенно уведомляем ВСЕХ подключенных клиентов о новом товаре!
io.emit('notification', { 
  message: `🚨 На склад поступил новый товар: ${newProduct.name}`,
  product: newProduct 
});
    // 4. Отправляем успешный ответ (статус 201 - Created)
    res.status(201).json(newProduct);

  } catch (error) {
    console.error("Ошибка при создании товара:", error);
    res.status(500).json({ error: "Не удалось создать товар. Возможно, такой SKU уже существует." });
  }
});

// --- ОБНОВЛЕНИЕ ТОВАРА (PATCH) ---
// Используем PATCH, так как обновляем только часть данных (например, только цену)
app.patch('/api/products/:id', async (req: Request, res: Response): Promise<any> => {
  try {
    const id = parseInt(req.params.id as string, 10);
    const { price, stock } = req.body;

    // Говорим Призме: найди товар по ID и обнови переданные поля
    const updatedProduct = await prisma.product.update({
      where: { id: id },
      data: {
        price: price,
        stock: stock
      }
    });

    res.json(updatedProduct);
  } catch (error) {
    console.error("Ошибка при обновлении товара:", error);
    res.status(500).json({ error: "Не удалось обновить товар. Возможно, ID не существует." });
  }
});

// --- УДАЛЕНИЕ ТОВАРА (DELETE) ---
app.delete('/api/products/:id', async (req: Request, res: Response): Promise<any> => {
  try {
    const id = parseInt(req.params.id as string, 10);

    // Удаляем из базы
    await prisma.product.delete({
      where: { id: id }
    });

    res.json({ message: "Товар успешно удален со склада" });
  } catch (error) {
    console.error("Ошибка при удалении товара:", error);
    res.status(500).json({ error: "Не удалось удалить товар." });
  }
});

// Запуск сервера (теперь через httpServer, чтобы работали и REST, и Сокеты)
httpServer.listen(PORT, () => {
  console.log(`B2B Hub Бекенд запущено на порту ${PORT} 🚀`);
});