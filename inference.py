import asyncio
import json
import base64
import cv2
import torch
import torchvision.transforms as T
from torchvision.models import resnet18, ResNet18_Weights
import numpy as np
import asyncpg
from aiokafka import AIOKafkaConsumer
import os
import sys

DB_CONFIG = {
    'user': 'postgres',
    'password': 'mysecretpassword',
    'database': 'postgres',
    'host': 'localhost',
    'port': 5432,
}

KAFKA_TOPIC = "inference_frames"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

device = "cuda" if torch.cuda.is_available() else "cpu"

# путь к локальному файлу весов
weights_path = os.path.join(os.path.dirname(__file__), "resnet18-f37072fd.pth")

# Берём объект метаданных (можно использовать для категорий), но не полагаемся на наличие mean/std
weights_meta = ResNet18_Weights.DEFAULT

# Создаём модель без автоматической загрузки весов
model = resnet18(weights=None)
model.to(device)
model.eval()

# Функция загрузки локальных весов (при ошибке загрузки будет исключение)
def load_local_weights(model, path, device):
    state = torch.load(path, map_location=device)

    # Если в файле лежит словарь с ключом 'state_dict' или 'model_state_dict', извлечём его
    if isinstance(state, dict):
        if 'model_state_dict' in state:
            state_dict = state['model_state_dict']
        elif 'state_dict' in state:
            state_dict = state['state_dict']
        else:
            state_dict = state
    else:
        raise RuntimeError(f"Unexpected checkpoint type: {type(state)}")

    # Попытка загрузить напрямую
    try:
        model.load_state_dict(state_dict)
    except RuntimeError:
        # Если ключи имеют префикс "module.", удаляем префикс и пробуем снова
        new_state = {}
        for k, v in state_dict.items():
            new_k = k.replace("module.", "") if k.startswith("module.") else k
            new_state[new_k] = v
        model.load_state_dict(new_state)

# Загружаем веса (без try/except по твоему требованию — исключение будет проброшено наружу)
load_local_weights(model, weights_path, device)
print(f"[Model] Loaded local weights from {weights_path}")

# Вписываем mean/std вручную (ImageNet по умолчанию)
mean = [0.485, 0.456, 0.406]
std  = [0.229, 0.224, 0.225]

# Берём категории из meta, если есть; иначе — генерация numeric placeholders
meta = getattr(weights_meta, "meta", {}) or {}
imagenet_labels = meta.get("categories")
if not imagenet_labels:
    imagenet_labels = [f"class_{i}" for i in range(1000)]
    print("[Model] ImageNet categories not found in weights meta; using numeric placeholders class_0..class_999")

# Трансформации (используем PIL конвертер + нормализацию из вручную заданных mean/std)
transform = T.Compose([
    T.ToPILImage(),
    T.Resize((224, 224)),
    T.ToTensor(),
    T.Normalize(mean=mean, std=std)
])


async def decode_and_classify(scenario_id, frame_index, image_base64):
    def process():
        # декодируем base64 в numpy-байты и в изображение OpenCV
        img_bytes = base64.b64decode(image_base64)
        img_np = np.frombuffer(img_bytes, dtype=np.uint8)
        img = cv2.imdecode(img_np, cv2.IMREAD_COLOR)
        if img is None:
            raise ValueError("cv2.imdecode returned None (image decode failed)")

        img_rgb = cv2.cvtColor(img, cv2.COLOR_BGR2RGB)

        tensor = transform(img_rgb).unsqueeze(0).to(device)
        with torch.no_grad():
            output = model(tensor)
            class_idx = int(output.argmax(dim=1).item())
            class_name = imagenet_labels[class_idx]

        return class_name

    return await asyncio.to_thread(process)


async def handle_message(msg, pool):
    # msg.value — value_deserializer преобразовал в dict
    data = msg.value
    scenario_id = data["scenario_id"]
    frame_index = data["frame_index"]
    image_base64 = data["image_base64"]

    obj = await decode_and_classify(scenario_id, frame_index, image_base64)

    # acquire возвращает connection
    async with pool.acquire() as conn:
        if frame_index == 0:
            await conn.execute("UPDATE scenarios SET predict=$1 WHERE id=$2;", obj, scenario_id)
        else:
            row = await conn.fetchrow("SELECT predict FROM scenarios WHERE id=$1;", scenario_id)
            current = row["predict"] or ""
            updated = f"{current} {obj}".strip()
            await conn.execute("UPDATE scenarios SET predict=$1 WHERE id=$2;", updated, scenario_id)

    print(f"[Inference] Frame {frame_index} of scenario {scenario_id} → predicted: {obj}")


async def main():
    pool = await asyncpg.create_pool(**DB_CONFIG)

    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id='inference-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    await consumer.start()

    print("[Inference] Waiting for frames...")
    try:
        async for msg in consumer:
            # msg — объект aiokafka.consumer.record.ConsumerRecord
            await handle_message(msg, pool)
    finally:
        await consumer.stop()
        # корректное закрытие пула
        pool.close()
        await pool.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
