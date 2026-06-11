import json
import threading
import requests
import logging

import constants
from Config import config
from directum_service import DirectumClient


class RMSClient:
    def __init__(self):
        self.headers = {
            'Content-Type': 'application/xml',
        }
        self.logger = logging.getLogger('RMSClient')
        self.directum_client = DirectumClient()

    def get_employee_relatives(self, employees_data):
        """Получить список родственников сотрудников из системы RMS.
        Метод отправляет запрос в систему (RMS) и получает полный список
        родственников всех сотрудников, идентифицируя их по RmsId, которые могут являться аффилированными лицами.
        """

        try:
            json_string = json.dumps(employees_data, ensure_ascii=False)
            payload = json_string.encode('latin-1', errors='replace')

            response = requests.post(
                config.RMS_SEND_DATA,
                headers=self.headers,
                data=payload,
                timeout=30
            )

            response.raise_for_status()

            data = response.json()


            return {
                'success': True,
                'status_code': response.status_code,
                'relativesList': data

            }

        except Exception as e:
            error_msg = f"Ошибка получения данных из RMS: {e}"
            self.logger.error(error_msg)
            return {"success": False, "error": str(e)}
