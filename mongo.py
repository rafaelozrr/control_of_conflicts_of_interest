from pymongo import MongoClient, ASCENDING
from Config import Config


class MongoDBClient:
    def __init__(self):
        # Получаем конфиг из класса Config
        mongo_config = Config.MONGO_CONFIG

        # Подключение к MongoDB с аутентификацией
        self.client = MongoClient(
            mongo_config['MONGO_URL'],
            username=mongo_config['MONGO_USER'],
            password=mongo_config['MONGO_PSW'],
            authSource='admin'
        )

        # Получаем имя БД из URL или используем по умолчанию
        db_name = 'fns_data'  # или извлеките из URL если нужно
        self.db = self.client[db_name]

        # Коллекции
        self.ul = self.db.ul  # юрлица
        self.ip = self.db.ip  # ип

        print(f"✅ Подключено к MongoDB: {mongo_config['MONGO_URL']}")

    def create_indexes(self):
        """Создание индексов для ускорения поиска"""
        self.ul.create_index([("ОГРН", ASCENDING)], name="ogrn_idx")
        self.ul.create_index([("ИНН", ASCENDING)], name="inn_idx")
        self.ul.create_index([("НаимЮЛПолн", ASCENDING)], name="name_idx")

        self.ip.create_index([("ОГРНИП", ASCENDING)], name="ogrnip_idx")
        self.ip.create_index([("ИННФЛ", ASCENDING)], name="innfl_idx")

        print("✅ Индексы созданы")

    def close(self):
        """Закрытие соединения"""
        self.client.close()