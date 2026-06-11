import cherrypy
import os
import requests
import json
import constants
from fns_service import FNSClient
from Config import config
from apscheduler.schedulers.background import BackgroundScheduler
from directum_service import DirectumClient
from rms_service import RMSClient
from apscheduler.triggers.cron import CronTrigger
import atexit
from datetime import datetime
import logging
import threading
from procurement_excel_parser import ProcurementParser

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/fns_server.log', encoding='utf-8'),
    ]
)


class FNSWebServer:

    def __init__(self):
        self.fns_client = FNSClient(
            cert_path=config.SSL_CERT_PATH,
            key_path=config.SSL_KEY_PATH,
            log_file=config.LOG_FILE
        )
        self.directum_client = DirectumClient()
        self.rms_client = RMSClient()
        self.fns_client.ftp_connection()
        self.procurement_parser = ProcurementParser()

        job_defaults = {
            'coalesce': True,
            'max_instances': 1,
            'misfire_grace_time': 7200
        }

        self.scheduler = BackgroundScheduler(job_defaults=job_defaults, timezone='Europe/Moscow')
        self.setup_scheduler()
        self.check_and_run_missed_tasks()

    def setup_scheduler(self):
        self.scheduler.add_job(
            self.update_fns_database,
            'cron',
            day_of_week='sat',
            hour=23,
            minute=0,
            id='weekly_fns_update',
            replace_existing=True
        )

        self.scheduler.add_job(
            self.biweekly_sync_wrapper,
            'cron',
            day_of_week='fri',
            hour=21,
            minute=0,
            id='biweekly_sync_affiliated_person',
            replace_existing=True
        )

        self.scheduler.start()
        atexit.register(lambda: self.scheduler.shutdown(wait=False))

    def biweekly_sync_wrapper(self):
        """Обертка для запуска процесса синхронизации списка аффилированных лиц раз в две недели"""
        try:
            week_number = datetime.now().isocalendar()[1]

            if week_number % 2 == 0:
                result = self.sync_affiliated_person()
                logging.info(f'Синхронизация аффилированных лиц завершена (неделя: {week_number})')
                return result
            else:
                logging.info(f'Синхронизация пропущена - неделя {week_number} не является неделей обновления')
                return {"success": True, "message": f"Неделя {week_number} - пропуск"}
        except Exception as e:
            logging.error(f"Ошибка в biweekly_sync_wrapper: {e}")
            return {"success": False, "message": str(e)}

    def check_and_run_missed_tasks(self):
        now = datetime.now()

        if now.weekday() == 5 and now.hour >= 23:
            logging.info("Обнаружен пропущенный запуск update_fns_database, повторный запуск")
            threading.Thread(target=self.update_fns_database, daemon=True).start()

        if now.weekday() == 4 and now.hour >= 21:
            logging.info("Обнаружен пропущенный запуск biweekly_sync_wrapper, повторный запуск")
            threading.Thread(target=self.biweekly_sync_wrapper, daemon=True).start()

    @cherrypy.expose
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def sync_affiliated_person(self, max_retries=15, batch_size=20):
        """Синхронизация аффилированных лиц (родственников сотрудников) с Directum."""

        try:
            response = self.directum_client.initiate_RMSID_acquisition()
            if not response['success']:
                return response

            employees = response['employees']
            subjects_data = employees.get('value', '[]')

            if subjects_data == '[]':
                employees_data = []
            else:
                try:
                    json_str = subjects_data.replace('id:', '"id":') \
                        .replace('RmsId:', '"RmsId":') \
                        .replace('LastName:', '"LastName":') \
                        .replace('FirstName:', '"FirstName":') \
                        .replace('MiddleName:', '"MiddleName":')

                    import re
                    json_str = re.sub(r':\s*([А-Яа-яЁёA-Za-z\(\)\.]+[А-Яа-яЁёA-Za-z\s\-\(\)\.]*)', r': "\1"', json_str)

                    all_fields = ['id', 'RmsId', 'LastName', 'FirstName', 'MiddleName']

                    for field in all_fields:
                        json_str = re.sub(fr'("{field}":)\s*,', fr'\1 "",', json_str)
                        json_str = re.sub(fr'("{field}":)\s*}}', fr'\1 "" }}', json_str)

                    employees_data = json.loads(json_str)

                except Exception as e:
                    logging.error(
                        f"Ошибка преобразования данных сотрудников из Directum. Полученный формат некорректен: {e}")
                    employees_data = []

            if not employees_data:
                logging.error(f"Нет данных по сотрудникам для отправки")
                return {
                    'success': False,
                    'info': 'Нет данных по сотрудникам для отправки'
                }
            else:
                relatives_response = self.rms_client.get_employee_relatives(employees_data)
                if not relatives_response['success']:
                    logging.error(f"Не удалось получить родственников: {relatives_response['error']}")
                    return {
                        'success': False,
                        'info': 'Не удалось получить родственников'
                    }
                # Отправка данных в Directum пачками (по 20 человек)
                attempt = 0
                while max_retries > attempt:
                    send_response = self.directum_client.upload_relatives_to_directum(
                        relatives_response["relativesList"],
                        batch_size=batch_size
                    )

                    if send_response.get('success') and send_response.get('total_sent', 0) > 0:
                        return {
                            "method": 'GET',
                            "success": True,
                            "partial_success": send_response.get('partial_success', False),
                            "message": f"Данные успешно синхронизированы. Отправлено {send_response['total_sent']} из {len(relatives_response['relativesList'])} родственников",
                            "relatives_sent": send_response['total_sent'],
                            "total_relatives": len(relatives_response['relativesList']),
                            "batches_sent": send_response.get('successful_batches', 0),
                            "total_batches": send_response.get('total_batches', 0),
                            "unsent_batches": send_response.get('unsent_batches', 0)
                        }

                    if attempt < max_retries - 1:
                        wait_time = 30 * (attempt + 1)
                        logging.info(f"Ожидание {wait_time} секунд перед следующей попыткой...")
                        import time
                        time.sleep(wait_time)

                    attempt += 1

                logging.error(f"Все {max_retries} попыток отправки провалились")
                return {
                    "method": 'GET',
                    "success": False,
                    "message": f"Ошибка отправки после {max_retries} попыток",
                    "subjects_count": len(employees_data)
                }

        except Exception as e:
            error_msg = f"Ошибка синхронизации с Directum: {str(e)}"
            logging.error(error_msg)
            return {
                'success': False,
                'message': error_msg
            }

    @cherrypy.expose
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def sync_fio_with_directum(self):
        try:
            if not self.fns_client.db:
                connection_result = self.fns_client.connection_to_fns_data()
                if not connection_result['success']:
                    return {
                        "success": False,
                        "message": f"Ошибка подключения к БД: {connection_result['error']}"
                    }

            res = self.directum_client.participantsPCOIChek()
            print(res)

            response = self.directum_client.initiate_fio_verification()
            print(f"Ответ от Directum: {response}")
            if not response['success']:
                return response

            data = response['data']
            value_data = data.get('value', '[]')
            print(f"Длина сырых данных: {len(value_data)} символов")

            if value_data == '[]':
                subjects_data = []
            else:
                try:

                    json_str = value_data.replace('Id:', '"Id":').replace('TIN:', '"TIN":')

                    import re

                    def add_quotes(match):
                        return f'{match.group(1)}: "{match.group(2)}"'

                    pattern = r'("Id"|"TIN"):\s*(\d+)'
                    json_str = re.sub(pattern, add_quotes, json_str)

                    subjects_data = json.loads(json_str)

                except Exception as e:
                    logging.error(f"Ошибка обработки данных: {e}")

                    import re
                    subjects_data = []

                    pattern = r'Id:\s*(\d+).*?TIN:\s*(\d+)'
                    matches = re.findall(pattern, value_data, re.DOTALL)

                    for id_val, tin_val in matches:
                        subjects_data.append({
                            'Id': int(id_val),
                            'TIN': tin_val
                        })

            unknown = []
            persons = []

            for subject in subjects_data:
                inn = str(subject.get('TIN', ''))
                rms_id = subject.get('Id')

                if isinstance(rms_id, str):
                    try:
                        rms_id = int(rms_id)
                    except:
                        pass

                if not inn or rms_id is None:
                    error_msg = f"Некорректная запись от Directum: subject={subject}"
                    logging.warning(error_msg)
                    continue

                inn_clean = inn.strip()

                if len(inn_clean) == config.IP_LENGTH_INN:
                    ip_string = self.fns_client.db.ip.find_one({'ИННФЛ': inn_clean})
                    if ip_string and ip_string.get('ФИО'):
                        persons.append({
                            'Id': rms_id,
                            'FirstName': ip_string['ФИО'].get('Имя', ''),
                            'MiddleName': ip_string['ФИО'].get('Отчество', ''),
                            'LastName': ip_string['ФИО'].get('Фамилия', '')
                        })
                    else:
                        unknown.append({
                            'warning': f'{inn_clean} ИНН в базе данных не найден (ФЛ)'
                        })

                elif len(inn_clean) == 10:
                    ul_string = self.fns_client.db.ul.find_one({'ИНН': inn_clean})
                    if ul_string and ul_string.get('ДолжностныеЛица'):
                        for person in ul_string['ДолжностныеЛица']:
                            fio = person.get('ФИО', {})
                            persons.append({
                                'Id': rms_id,
                                'FirstName': fio.get('Имя', ''),
                                'MiddleName': fio.get('Отчество', ''),
                                'LastName': fio.get('Фамилия', '')
                            })
                    else:
                        unknown.append({
                            'warning': f'{inn_clean} ИНН в базе данных не найден (ЮЛ)'
                        })
                else:
                    unknown.append({
                        'warning': f'{inn_clean} ИНН некорректной длины: {len(inn_clean)}'
                    })

            print(f"Найдено персон: {(persons)}")

            if persons:

                send_result = self.directum_client.send_fio_data(persons)
                print(f"Результат отправки: {send_result}")
            else:
                print("Нет данных для отправки")

            return {
                "method": 'GET',
                "success": True,
                "found_persons": len(persons),
                "not_found": len(unknown),
                "total_records": len(subjects_data)
            }

        except Exception as e:
            error_msg = f"Ошибка синхронизации с Directum: {str(e)}"
            logging.error(error_msg, exc_info=True)
            return {
                'success': False,
                'message': error_msg
            }

    @cherrypy.expose
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def update_fns_database(self):
        """
          Обновление базы данных ФНС:
        - Скачивает актуальные архивы ЕГРЮЛ/ЕГРИП с FTP ФНС
        - Распаковывает и парсит данные
        - Сохраняет в локальную БД для быстрого поиска ФИО по ИНН
        """
        try:
            logging.info(f"Запуск обновления БД ФНС в {datetime.now()}")
            result = {
                "success": True,
                "message": "Обновление БД запущено",
                "downloaded_files": []
            }

            folders_config = [
                {
                    'name': 'EGRIP',
                    'base_folder': 'EGRIP_406',
                    'download_path': config.EGRIP_DOWNLOAD_PATH
                },
                {
                    'name': 'EGRUL',
                    'base_folder': 'EGRUL_407',
                    'download_path': config.EGRUL_DOWNLOAD_PATH
                }
            ]

            for folder in folders_config:

                latest_folder = self.fns_client.get_latest_date_folder(folder['base_folder'])
                if not latest_folder:
                    logging.warning(f"Не найдены папки в {folder['base_folder']}")
                    continue

                archives = self.fns_client.get_archive_from_date_folder(folder['base_folder'], latest_folder)
                if not archives:
                    logging.warning(f"Не найдены архивы в {folder['base_folder']}/{latest_folder}")
                    continue

                folder_path = f"{folder['base_folder']}/{latest_folder}"
                success = self.fns_client.download_archive(folder_path, archives, folder['download_path'])

                if success:
                    result["downloaded_files"].extend([
                        f"{folder['name']}: {archive}" for archive in archives
                    ])

            if not result["downloaded_files"]:
                result["message"] = "Архивы не найдены или не скачаны"
            else:
                result["message"] = f"Скачано {len(result['downloaded_files'])} архивов"

            logging.info(f"Скачивание завершено: {result['message']}")

            processing_result = self.fns_client.process_downloaded_archives()

            result["processing_result"] = processing_result

            if processing_result["success"]:
                result[
                    "message"] += f". Обработано: ЕГРЮЛ={processing_result['egrul_processed']}, ЕГРИП={processing_result['egrip_processed']}"
                logging.info(f"Обновление БД завершено: {result['message']}")

                cleanup_result = self.fns_client.cleanup_downloaded_archives()
                result["cleaned_files"] = cleanup_result["cleaned_files"]
                result["cleanup_message"] = cleanup_result["message"]
            else:
                result["message"] += f". Ошибка обработки: {processing_result.get('message', 'Unknown error')}"
                result["success"] = False
                logging.info(f"Обновление БД завершено с ошибками: {result['message']}")

            return result

        except Exception as e:
            error_msg = f"Ошибка при скачивании архивов: {str(e)}"
            logging.error(error_msg)
            return {
                "success": False,
                "message": error_msg,
                "downloaded_files": []
            }

    @cherrypy.expose
    @cherrypy.tools.json_out()
    def check_health(self):
        """Проверка работоспособности"""
        status = {
            "status": "healthy",
            "timestamp": datetime.now().isoformat(),
            "services": {
                "database": bool(self.fns_client.db),
                "scheduler": self.scheduler.running if hasattr(self, 'scheduler') else False,
                "ftp_connection": hasattr(self.fns_client, 'ftp') and self.fns_client is not None
            }
        }
        return status

    @cherrypy.expose
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def test_reload(self):
        result = self.procurement_parser.send_file('temp/Сведения об участниках Сбер (8).xlsx')
        return result


def start_server():
    cherrypy.config.update(config.SERVER_CONFIG)
    cherrypy.quickstart(FNSWebServer())


if __name__ == "__main__":
    start_server()
