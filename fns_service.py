import logging
from datetime import datetime
import requests
import pymongo
import urllib3
import ssl
import os
import re
from bs4 import BeautifulSoup
from Config import config
from egrul_parser import EGRULAdvancedParser
from egrip_parser import EGRIPAdvancedParser

urllib3.disable_warnings()


class FNSClient:
    def __init__(self, cert_path=None, key_path=None, log_file=config.LOG_FILE):
        self.cert_path = cert_path
        self.key_path = key_path
        self.session = None
        self.db = None
        self.logger = logging.getLogger('FNSClient')

    def ftp_connection(self):
        """
        Подключение к FTP-серверу ФНС с SSL-аутентификацией.

        Использует клиентские сертификаты для доступа к официальным данным
        реестров ЕГРЮЛ и ЕГРИП. Настройки SSL адаптированы под требования ФНС.
        :return:
        """
        try:
            context = ssl.create_default_context()
            context.set_ciphers('DEFAULT:@SECLEVEL=1')
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE

            class CustomHTTPAdapter(requests.adapters.HTTPAdapter):
                def init_poolmanager(self, *args, **kwargs):
                    kwargs['ssl_context'] = context
                    return super().init_poolmanager(*args, **kwargs)

            self.session = requests.Session()
            self.session.cert = (self.cert_path, self.key_path)
            self.session.verify = False
            self.session.mount('https://', CustomHTTPAdapter())

            response = self.session.get(config.FTP_URL, timeout=30)
            self.logger.info(f"FTP подключение установлено, статус: {response.status_code}")
            return True

        except Exception as e:
            self.logger.error(f"Ошибка подключения к FTP: {e}")
            return False

    def get_archives_list(self, folder_path):
        if not self.session:
            return []

        try:
            response = self.session.get(f"{config.FTP_URL}?dir={folder_path}")
            soup = BeautifulSoup(response.text, 'html.parser')

            archives = [
                item.get('data-name', '')
                for item in soup.find_all('li', attrs={"data-name": True})
                if item.get('data-name', '').endswith('.zip')
            ]

            self.logger.info(f"Найдено архивов в {folder_path}: {len(archives)}")
            return archives

        except Exception as e:
            self.logger.error(f"Ошибка получения списка архивов: {e}")
            return []

    def connection_to_fns_data(self):
        """Подключение к собственной локальной БД ФНС.
        База содержит распарсенные данные из ЕГРЮЛ/ЕГРИП и используется
        для быстрого поиска ФИО по ИНН в рамках интеграции с Directum.
        """
        try:
            self.db = pymongo.MongoClient(
                config.MONGO_URL,
                username=config.MONGO_USER,
                password=config.MONGO_PSW
            )[config.MONGO_DB_NAME]
            return {'success': True, 'message': 'Подключено'}
        except Exception as e:
            self.logger.error(f"Ошибка подключения к MongoDB: {e}")
            return {'success': False, 'error': str(e)}

    def get_latest_date_folder(self, base_folder):
        if not self.session:
            return None

        try:
            response = self.session.get(f'{config.FTP_URL}?dir={base_folder}')
            soup = BeautifulSoup(response.text, 'html.parser')

            date_folders = [
                item.get('data-name', '')
                for item in soup.find_all('li', attrs={"data-name": True})
                if re.match(r'^\d{2}\.\d{2}\.\d{4}$', item.get('data-name', ''))
            ]

            if not date_folders:
                return None

            date_folders.sort(key=lambda x: datetime.strptime(x, '%d.%m.%Y'))
            latest = date_folders[-1]
            self.logger.info(f"Последняя дата в {base_folder}: {latest}")
            return latest

        except Exception as e:
            self.logger.error(f"Ошибка поиска папок: {e}")
            return None

    def get_archive_from_date_folder(self, base_folder, date_folder):
        if not self.session:
            return None

        try:
            folder_path = f'{base_folder}/{date_folder}'
            return self.get_archives_list(folder_path)
        except Exception as e:
            self.logger.error(f"Ошибка получения архивов: {e}")
            return None

    def _download_single_archive(self, folder_path, file_name, local_folder='downloads'):
        try:
            os.makedirs(local_folder, exist_ok=True)
            local_path = os.path.join(local_folder, file_name)
            url = f"{config.FTP_URL}/{folder_path}/{file_name}"

            response = self.session.get(url, stream=True, timeout=60,
                                        headers={'Accept': 'application/octet-stream'})

            if response.status_code == 200:
                with open(local_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        if chunk:
                            f.write(chunk)

                if os.path.exists(local_path) and os.path.getsize(local_path) > 0:
                    file_size = os.path.getsize(local_path)
                    self.logger.info(f"Архив скачан: {file_name} ({file_size} bytes)")
                    return True

            self.logger.error(f"Ошибка скачивания {file_name}, статус: {response.status_code}")
            return False

        except Exception as e:
            self.logger.error(f"Ошибка скачивания {file_name}: {e}")
            return False

    def download_archive(self, folder_path, archives_list, local_folder='downloads'):
        if not self.session:
            return False

        if isinstance(archives_list, list):
            success_count = sum(
                1 for archive in archives_list
                if self._download_single_archive(folder_path, archive, local_folder)
            )
            self.logger.info(f"📥 Скачано архивов: {success_count}/{len(archives_list)}")
            return success_count > 0

        return self._download_single_archive(folder_path, archives_list, local_folder)

    def process_downloaded_archives(self):
        """
        Обработка всех скачанных архивов ЕГРЮЛ и ЕГРИП с сохранением в БД.

        Returns:
            dict: Результат обработки с количеством обработанных записей
        """
        try:
            self.logger.info("🔄 Запуск обработки скачанных архивов ЕГРЮЛ/ЕГРИП")

            if not self.db:
                connection_result = self.connection_to_fns_data()
                if not connection_result['success']:
                    return connection_result

            results = {
                'success': True,
                'egrul_processed': 0,
                'egrip_processed': 0,
                'total_processed': 0,
                'errors': []
            }

            # Обработка ЕГРЮЛ архивов
            egrul_result = self._process_egrul_archives()
            if egrul_result['success']:
                results['egrul_processed'] = egrul_result['processed']
                results['total_processed'] += egrul_result['processed']
                self.logger.info(f"✅ ЕГРЮЛ: обработано {egrul_result['processed']} юрлиц")
            else:
                results['errors'].append(f"EGRUL: {egrul_result['error']}")
                self.logger.error(f"❌ ЕГРЮЛ: {egrul_result['error']}")

            # Обработка ЕГРИП архивов
            egrip_result = self._process_egrip_archives()
            if egrip_result['success']:
                results['egrip_processed'] = egrip_result['processed']
                results['total_processed'] += egrip_result['processed']
                self.logger.info(f"✅ ЕГРИП: обработано {egrip_result['processed']} ИП")
            else:
                results['errors'].append(f"EGRIP: {egrip_result['error']}")
                self.logger.error(f"❌ ЕГРИП: {egrip_result['error']}")

            # Формируем итоговое сообщение
            if results['errors']:
                results['success'] = False
                results['message'] = (
                    f"Обработано: ЕГРЮЛ={results['egrul_processed']}, "
                    f"ЕГРИП={results['egrip_processed']}. "
                    f"Ошибки: {', '.join(results['errors'])}"
                )
            else:
                results['message'] = (
                    f"Успешно обработано: ЕГРЮЛ={results['egrul_processed']}, "
                    f"ЕГРИП={results['egrip_processed']}. "
                    f"Всего: {results['total_processed']} записей"
                )

            self.logger.info(f"🎯 Обработка архивов завершена: {results['message']}")
            return results

        except Exception as e:
            error_msg = f"Критическая ошибка при обработке архивов: {str(e)}"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg}

    def _process_egrul_archives(self):
        """
        Обработка архивов ЕГРЮЛ и сохранение в БД.
        ЗАПУСКАЕТСЯ В ОТДЕЛЬНОМ ПРОЦЕССЕ чтобы избежать WinError 31.
        """
        try:
            self.logger.info("🔍 Начинаем обработку архивов ЕГРЮЛ")

            if not os.path.exists(config.EGRUL_DOWNLOAD_PATH):
                return {'success': False, 'error': f"Директория не найдена: {config.EGRUL_DOWNLOAD_PATH}"}

            if 'ul' not in self.db.list_collection_names():
                self.db.create_collection('ul')
                self.logger.info("✅ Создана коллекция 'ul' для ЕГРЮЛ")

            # ⚠️ ВАЖНО: Запускаем в отдельном процессе
            import subprocess
            import sys
            
            # Команда для запуска парсера в отдельном процессе
            script = f"""
import sys
sys.path.append(r'C:\\\\sites\\\\integration_fns')
from egrul_parser import EGRULAdvancedParser
from pymongo import MongoClient
from Config import config

client = MongoClient(config.MONGO_URL, 
                     username=config.MONGO_USER, 
                     password=config.MONGO_PSW)
db = client[config.MONGO_DB_NAME]

parser = EGRULAdvancedParser(db.ul)
result = parser.parse_all_zip_archives(r'{config.EGRUL_DOWNLOAD_PATH}')
print(f"RESULT_EGRUL:{{result}}")
"""

            self.logger.info("🚀 Запускаем ЕГРЮЛ парсер в отдельном процессе...")
            
            result = subprocess.run(
                [sys.executable, "-c", script],
                capture_output=True,
                text=True,
                timeout=3600,  # 1 час таймаут
                cwd=os.path.dirname(__file__)
            )
            
            self.logger.info(f"Вывод ЕГРЮЛ парсера:\n{result.stdout}")
            if result.stderr:
                self.logger.error(f"Ошибки ЕГРЮЛ парсера:\n{result.stderr}")
            
            # Парсим результат
            import re
            result_match = re.search(r"RESULT_EGRUL:(\d+)", result.stdout)
            
            if result_match:
                processed_count = int(result_match.group(1))
                self.logger.info(f"✅ ЕГРЮЛ: обработано {processed_count} юрлиц")
                
                return {
                    'success': True,
                    'processed': processed_count,
                    'updated': 0  # Можно получить из парсера если нужно
                }
            else:
                error_msg = f"Не удалось получить результат ЕГРЮЛ: {result.stdout[:200]}"
                self.logger.error(error_msg)
                return {'success': False, 'error': error_msg}

        except subprocess.TimeoutExpired:
            error_msg = "Таймаут обработки ЕГРЮЛ (1 час)"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg}
        except Exception as e:
            error_msg = f"Ошибка обработки ЕГРЮЛ: {str(e)}"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg}

    def _process_egrip_archives(self):
        """
        Обработка архивов ЕГРИП и сохранение в БД.
        ЗАПУСКАЕТСЯ В ОТДЕЛЬНОМ ПРОЦЕССЕ чтобы избежать WinError 31.
        """
        try:
            self.logger.info("🔍 Начинаем обработку архивов ЕГРИП")

            if not self.db:
                connection_result = self.connection_to_fns_data()
                if not connection_result['success']:
                    return {'success': False,
                            'error': f"Не удалось подключиться к БД: {connection_result.get('error')}"}

            if not os.path.exists(config.EGRIP_DOWNLOAD_PATH):
                return {'success': False, 'error': f"Директория не найдена: {config.EGRIP_DOWNLOAD_PATH}"}

            if 'ip' not in self.db.list_collection_names():
                self.db.create_collection('ip')
                self.logger.info("✅ Создана коллекция 'ip' для ЕГРИП")

            # ⚠️ ВАЖНО: Запускаем в отдельном процессе
            import subprocess
            import sys
            
            # Команда для запуска парсера в отдельном процессе
            script = f"""
import sys
sys.path.append(r'C:\\\\sites\\\\integration_fns')
from egrip_parser import EGRIPAdvancedParser
from pymongo import MongoClient
from Config import config

client = MongoClient(config.MONGO_URL, 
                     username=config.MONGO_USER, 
                     password=config.MONGO_PSW)
db = client[config.MONGO_DB_NAME]

parser = EGRIPAdvancedParser(db.ip)
result = parser.parse_all_zip_archives(r'{config.EGRIP_DOWNLOAD_PATH}')
print(f"RESULT_EGRIP:{{result}}")
"""

            self.logger.info("🚀 Запускаем ЕГРИП парсер в отдельном процессе...")
            
            result = subprocess.run(
                [sys.executable, "-c", script],
                capture_output=True,
                text=True,
                timeout=3600,  # 1 час таймаут
                cwd=os.path.dirname(__file__)
            )
            
            self.logger.info(f"Вывод ЕГРИП парсера:\n{result.stdout}")
            if result.stderr:
                self.logger.error(f"Ошибки ЕГРИП парсера:\n{result.stderr}")
            
            # Парсим результат
            import re
            result_match = re.search(r"RESULT_EGRIP:(\d+)", result.stdout)
            
            if result_match:
                processed_count = int(result_match.group(1))
                self.logger.info(f"✅ ЕГРИП: обработано {processed_count} ИП")
                
                return {
                    'success': True,
                    'processed': processed_count,
                    'updated': 0  # Можно получить из парсера если нужно
                }
            else:
                error_msg = f"Не удалось получить результат ЕГРИП: {result.stdout[:200]}"
                self.logger.error(error_msg)
                return {'success': False, 'error': error_msg}

        except subprocess.TimeoutExpired:
            error_msg = "Таймаут обработки ЕГРИП (1 час)"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg}
        except Exception as e:
            error_msg = f"Ошибка обработки ЕГРИП: {str(e)}"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg}

    def cleanup_downloaded_archives(self):
        """
        Очистка скачанных архивов после успешной обработки.
        Удаляет ZIP файлы из папок ЕГРЮЛ и ЕГРИП.
        """
        try:
            self.logger.info("🔍 НАЧАЛО ОЧИСТКИ АРХИВОВ")

            cleaned_files = []
            folders_to_clean = [
                {
                    'name': 'EGRIP',
                    'path': config.EGRIP_DOWNLOAD_PATH
                },
                {
                    'name': 'EGRUL',
                    'path': config.EGRUL_DOWNLOAD_PATH
                }
            ]

            for folder in folders_to_clean:
                download_path = folder['path']

                if not os.path.exists(download_path):
                    self.logger.info(f"📁 Папка не существует: {download_path}")
                    continue

                zip_files = [f for f in os.listdir(download_path) if f.endswith('.zip')]

                if not zip_files:
                    self.logger.info(f"📭 В папке {folder['name']} нет архивов для удаления")
                    continue

                for zip_file in zip_files:
                    file_path = os.path.join(download_path, zip_file)
                    try:
                        os.remove(file_path)
                        cleaned_files.append(f"{folder['name']}: {zip_file}")
                    except Exception as e:
                        self.logger.error(f"⚠️ Не удалось удалить {zip_file}: {e}")

            message = f"Удалено архивов: {len(cleaned_files)}"
            self.logger.info(f"✅ Очистка завершена: {message}")

            return {
                "success": True,
                "cleaned_files": cleaned_files,
                "message": message
            }

        except Exception as e:
            error_msg = f"Ошибка при очистке архивов: {str(e)}"
            self.logger.error(error_msg)
            return {
                "success": False,
                "cleaned_files": [],
                "message": error_msg
            }
