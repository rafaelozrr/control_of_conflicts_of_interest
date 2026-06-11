import threading
import requests
import logging
from Config import config
import time
from datetime import datetime
import json
import os
import re
import glob


class DirectumClient:
    def __init__(self):
        self.headers = {
            'Host': config.DIRECTUM_HOST,
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'UserName': config.DIRECTUM_USER,
            'Password': config.DIRECTUM_PASSWORD,
            'Cookie': 'SRVNAME=directum-service1'
        }

        self.logger = logging.getLogger('DirectumClient')
        self._session = None

    @property
    def session(self):
        if self._session is None:
            self._session = self._create_session()
            self.logger.debug("Сессия с Directum создана")
        return self._session

    def _create_session(self):
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        retry = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "POST", "PUT", "DELETE"]
        )

        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=20,
            pool_maxsize=20,
            pool_block=False
        )

        session = requests.Session()
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update(self.headers)

        return session

    def participantsPCOIChek(self):
        try:
            response = self.session.post(
                config.DIRECTUM_PCOICheck,
                timeout=30
            )

            response.raise_for_status()
            data = response.json()

            return {
                'success': True,
                'data': data
            }

        except Exception as e:
            error_msg = f"Ошибка метода participantsPCOIChek {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}
    def initiate_fio_verification(self):
        """Инициировать проверку на стороне Directum и получить ИНН для поиска ФИО в БД ФНС."""
        try:
            response = self.session.post(
                config.DIRECTUM_BIDDERS_TIN_SYNC_API,
                timeout=30
            )
            response.raise_for_status()
            data = response.json()

            return {
                'success': True,
                'data': data
            }

        except Exception as e:
            error_msg = f"Ошибка при иницировании проверки и получении ИНН: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}

    def send_fio_data(self, persons_data):
        """Отправка найденных ФИО обратно в Directum."""
        try:
            payload = {
                "people": persons_data
            }

            response = self.session.post(
                config.DIRECTUM_SEND_FIO,
                json=payload,
                timeout=30,
                verify=False
            )
            print(f'Response send {response}')
            return {
                "success": True,
                "status_code": response.status_code
            }

        except Exception as e:
            error_msg = f"Ошибка отправки ФИО в Directum: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}

    def initiate_RMSID_acquisition(self):
        """Инициировать получение Id и RMSId сотрудников с Directum."""
        try:
            response = self.session.get(
                config.DIRECTUM_GET_EMPLOYEES,
                timeout=30
            )
            response.raise_for_status()
            data = response.json()

            return {
                'success': True,
                'employees': data
            }

        except Exception as e:
            error_msg = f"Ошибка при инициировании получения Id и RMSId сотрудников с Directum: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}

    def _send_single_batch(self, relatives_batch):
        """Отправка одной партии родственников работников в Directum.
        Отправляет часть данных (обычно 20-30 записей за запрос)
        """
        try:
            formatted_data = {
                "affiliatedPersons": []
            }

            for relative in relatives_batch:
                relative = self.split_fio_to_fields(relative)
                formatted_relative = {
                    "EmployeeId": relative.get('EmployeeId'),
                    "EmployeeRmsId": relative.get('EmployeeRmsId'),
                    "RmsId": relative.get('RmsId'),
                    "FirstName": "НЕТ" if relative.get('FirstName') in [None, ''] else relative.get('FirstName'),
                    "MiddleName": "НЕТ" if relative.get('MiddleName') in [None, ''] else relative.get('MiddleName'),
                    "LastName": "НЕТ" if relative.get('LastName') in [None, ''] else relative.get('LastName'),
                    "BirthdayDate": relative.get('BirthdayDate', '').split(' ')[0] if relative.get(
                        'BirthdayDate') else '',
                    "DegreeOfKinship": relative.get('DegreeOfKinship'),
                    "TIN": relative.get('TIN') if relative.get('TIN') is not None else '',
                    "PlaceOfWork": relative.get('PlaceOfWork') if relative.get('PlaceOfWork') is not None else '',
                    "RegistrationAddress": relative.get('RegistrationAddress') if relative.get(
                        'RegistrationAddress') is not None else '',
                    "ResidentialAddress": relative.get('ResidentialAddress') if relative.get(
                        'ResidentialAddress') is not None else ''
                }
                formatted_data["affiliatedPersons"].append(formatted_relative)

            self.logger.info(f'Отправка {len(formatted_data["affiliatedPersons"])} записей')
            self.logger.info(f'Отправка данных {(formatted_data["affiliatedPersons"])} ')

            response = self.session.post(
                config.DIRECTUM_SEND_AFFILIATED_PERSON,
                json=formatted_data,
                timeout=120,
                verify=False
            )
            response.raise_for_status()

            self.logger.info(f"Успешно отправлено {len(relatives_batch)} родственников")
            return {
                'success': True,
                'status_code': response.status_code
            }

        except Exception as e:
            error_msg = f"Ошибка при отправке родственников работников в Directum: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}

    def _send_with_retries(self, data_batch, batch_num, max_retries=3):
        """Отправка партии данных с повторными попытками при ошибках."""
        for attempt in range(max_retries):
            try:
                result = self._send_single_batch(data_batch)

                if result.get('success'):
                    return result
                else:
                    self.logger.warning(f"Попытка {attempt + 1} неудачна")

                    if attempt < max_retries - 1:
                        wait_time = 10 * (attempt + 1)
                        time.sleep(wait_time)

            except Exception as e:
                self.logger.error(f"Исключение на попытке {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(15 * (attempt + 1))

        return {"success": False,
                "error": f"Партия {batch_num} не отправлена после {max_retries} попыток"}

    def _save_unsent_batch(self, batch_num, batch_data):
        """Сохранение неотправленных партий данных в папку unsent_batches"""
        try:
            failed_dir = "unsent_batches"
            os.makedirs(failed_dir, exist_ok=True)

            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"failed_batch_{batch_num}_{timestamp}.json"
            filepath = os.path.join(failed_dir, filename)

            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(batch_data, f, ensure_ascii=False, indent=2)

            self.logger.info(f"Неудачная партия {batch_num} сохранена в {filepath}")
            return filepath

        except Exception as e:
            self.logger.error(f"Не удалось сохранить партию {batch_num}: {e}")
            return None

    def upload_relatives_to_directum(self, relatives, batch_size=20):
        """Загрузка родственников работников (аффилированных лиц) в систему Directum"""
        try:
            if not relatives:
                self.logger.info("Нет данных для отправки")
                return {'success': True, 'total_sent': 0}

            self.logger.info(f"Всего родственников: {len(relatives)}")

            batches = []
            for i in range(0, len(relatives), batch_size):
                batches.append(relatives[i:i + batch_size])

            self.logger.info(f"Разбито на {len(batches)} партий по {batch_size} записей")

            total_sent = 0
            successful_batches = []
            failed_batches = []

            for batch_num, batch in enumerate(batches, 1):
                self.logger.info(f"Партия {batch_num}/{len(batches)} ({len(batch)} записей)")

                # Отправка с повторными попытками
                result = self._send_with_retries(batch, batch_num)

                if result.get('success'):
                    total_sent += len(batch)
                    successful_batches.append(batch_num)
                    self.logger.info(f"✓ Партия {batch_num} успешно отправлена")
                else:
                    failed_batches.append(batch_num)
                    self._save_unsent_batch(batch_num, batch)
                    self.logger.warning(f"Партия {batch_num} не отправлена")

                if batch_num < len(batches):
                    wait_time = min(5 * batch_num, 30)
                    time.sleep(wait_time)

            self.logger.info(f"ИТОГ: отправлено {total_sent} из {len(relatives)} записей")

            if total_sent > 0:
                result_data = {
                    'success': True,
                    'partial_success': len(failed_batches) > 0,
                    'total_sent': total_sent,
                    'total_failed': len(relatives) - total_sent,
                    'successful_batches': len(successful_batches),
                    'unsent_batches': len(failed_batches),
                    'total_batches': len(batches),
                    'message': f'Отправлено {total_sent} из {len(relatives)} записей'
                }

                if failed_batches:
                    result_data['failed_batch_numbers'] = failed_batches

                return result_data
            else:
                error_msg = 'Все партии завершились ошибкой'
                self.logger.error(error_msg)
                return {
                    'success': False,
                    'error': error_msg,
                    'total_batches': len(batches)
                }

        except Exception as e:
            error_msg = f"Ошибка при загрузке родственников в Directum: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}

    def split_fio_to_fields(self, relative_data):
        """
        Разбивает поле FIO на отдельные компоненты, удаляя все значения в скобках
        И применяет эту же логику к уже существующим полям ФИО
        """

        def clean_fio_text(text):
            if not text:
                return text

            cleaned = re.sub(r'\s*\([^)]*\)\s*', ' ', text)
            cleaned = ' '.join(cleaned.split())
            return cleaned.strip()

        if 'FIO' in relative_data and relative_data['FIO']:
            cleaned_fio = clean_fio_text(relative_data['FIO'])
            fio_parts = cleaned_fio.split()

            if len(fio_parts) == 3:
                relative_data['LastName'] = fio_parts[0]
                relative_data['FirstName'] = fio_parts[1]
                relative_data['MiddleName'] = fio_parts[2]
            elif len(fio_parts) == 2:
                relative_data['LastName'] = fio_parts[0]
                relative_data['FirstName'] = fio_parts[1]
                relative_data['MiddleName'] = ''
            elif len(fio_parts) == 1:
                relative_data['LastName'] = fio_parts[0]
                relative_data['FirstName'] = ''
                relative_data['MiddleName'] = ''
            elif len(fio_parts) > 3:
                relative_data['LastName'] = fio_parts[0]
                relative_data['FirstName'] = fio_parts[1]
                relative_data['MiddleName'] = ' '.join(fio_parts[2:])

        for field in ['LastName', 'FirstName', 'MiddleName']:
            if field in relative_data and relative_data[field]:
                relative_data[field] = clean_fio_text(relative_data[field])

        return relative_data

    def _retry_unsent_batches(self):
        """Повторная отправка неотправленных данных."""
        try:
            unsent_dir = "unsent_batches"

            unsent_files = glob.glob(os.path.join(unsent_dir, "*.json"))

            if not unsent_files:
                self.logger.info('Неотправленных данных нет')
                return {
                    'success': True,
                    'message': 'Неотправленных данных нет'
                }

            self.logger.info(f'Запуск повторной отправки. Файлов: {len(unsent_files)}')

            successfully_sent = []
            total_sent = 0

            for filepath in unsent_files:
                filename = os.path.basename(filepath)

                try:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        batch_data = json.load(f)

                    if not batch_data:
                        self.logger.warning(f"Файл {filename} пуст")
                        continue

                    result = self._send_with_retries(batch_data, 0)

                    if result.get('success'):
                        records_count = len(batch_data)
                        total_sent += records_count
                        successfully_sent.append(filename)

                        try:
                            os.remove(filepath)
                            self.logger.info(f"{filename}: отправлено {records_count} записей")
                        except Exception as e:
                            self.logger.error(f"{filename}: ошибка удаления: {e}")

                    else:
                        self.logger.warning(f"{filename}: не отправлено")

                except Exception as e:
                    self.logger.error(f"Ошибка обработки {filename}: {e}")

            result = {
                'success': len(successfully_sent) > 0,
                'total_files': len(unsent_files),
                'successfully_sent': len(successfully_sent),
                'total_records_sent': total_sent,
                'message': f'Успешно отправлено {len(successfully_sent)} из {len(unsent_files)} файлов'
            }

            return result

        except Exception as e:
            error_msg = f"Ошибка при повторной отправке: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": error_msg}



