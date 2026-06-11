import pandas as pd
from typing import List
from pathlib import Path
from typing import Dict, List, Optional, Any

import constants
from models.procurement import ProcurementParticipant
from HTTPClient.client import HTTPClient


class ProcurementParser:
    def __init__(self):
        headers = {
            # 'Host': 'rx-test.gorodufa.ru',
            'Content-Type': 'application/json',
            'Accept': 'application/json',
        }
        self.hc = HTTPClient(default_headers=headers, username=constants.DIRECTUM_USER,
                             password=constants.DIRECTUM_PASSWORD)

    COLUMN_MAPPING = {
        'Номер закупки': 'Number',
        'Объект закупки': 'Subject',
        'Дата публикации': 'PublicationDate',
        'Заказчик': 'CustomerLegalName',
        'Участник закупки': 'ParticipiantName',
        'ИНН участника закупки': 'ParticipiantTIN',
        'КПП участника закупки': 'ParticipianKPP'
    }

    def send_folder(self, folder_path: str, file_extension: str = "xlsx") -> Dict[str, Any]:
        folder = Path(folder_path)

        if not folder.exists() or not folder.is_dir():
            return {
                "success": False,
                "error": f"Папка не существует {folder_path}"
            }

        excel_files = list(folder.glob(f"*.{file_extension}"))

        if not excel_files:
            return {
                "success": False,
                "error": f"Файлы .{file_extension} не найдены в папке: {folder_path}"
            }

        return excel_files

    def parse_file(self, file_path: str) -> List[ProcurementParticipant]:
        df = pd.read_excel(
            file_path,
            dtype=str,
            na_filter=False,
            keep_default_na=False
        )

        df.columns = df.columns.str.replace('"', '')
        df.columns = df.columns.str.replace('\n', '')
        df.columns = df.columns.str.replace('\r', '')
        df.columns = df.columns.str.strip()

        if 'Дата публикации' in df.columns:
            df['Дата публикации'] = pd.to_datetime(
                df['Дата публикации'],
                errors='coerce'
            )
            df['Дата публикации'] = df['Дата публикации'].dt.strftime('%d-%m-%Y')
            df['Дата публикации'] = df['Дата публикации'].fillna('')

        participants = []

        for idx, row in df.iterrows():
            participant = ProcurementParticipant(
                Number=str(row['Номер закупки']),
                Subject=str(row['Объект закупки']),
                PublicationDate=str(row['Дата публикации']),
                CustomerLegalName=str(row['Заказчик']).replace('"', ''),  # Это костыль, необходимо переделать
                ParticipantName=str(row['Участник закупки']).upper().replace("ИНДИВИДУАЛЬНЫЙ ПРЕДПРИНИМАТЕЛЬ", "ИП"),
                ParticipantTIN=str(row['ИНН участника закупки']),
                ParticipantTRRC=str(row['КПП участника закупки']),
            )

            commission = [
                'ФИНАНСОВОЕ УПРАВЛЕНИЕ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ПО ФИЗИЧЕСКОЙ КУЛЬТУРЕ И СПОРТУ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ТРАНСПОРТА И СВЯЗИ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ПО СТРОИТЕЛЬСТВУ, РЕМОНТУ ДОРОГ И ИСКУССТВЕННЫХ СООРУЖЕНИЙ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ПО ОПЕКЕ И ПОПЕЧИТЕЛЬСТВУ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ПО ОБЕСПЕЧЕНИЮ ЖИЗНЕДЕЯТЕЛЬНОСТИ ГОРОДА АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ КОММУНАЛЬНОГО ХОЗЯЙСТВА И БЛАГОУСТРОЙСТВА АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ КАПИТАЛЬНОГО СТРОИТЕЛЬСТВА АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ПО КУЛЬТУРЕ И ИСКУССТВУ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ЗЕМЕЛЬНЫХ И ИМУЩЕСТВЕННЫХ ОТНОШЕНИЙ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'КОНТРОЛЬНО-СЧЁТНАЯ ПАЛАТА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'КОМИТЕТ ПО ДЕЛАМ МОЛОДЁЖИ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'УПРАВЛЕНИЕ ОБРАЗОВАНИЯ АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'ГЛАВНОЕ УПРАВЛЕНИЕ АРХИТЕКТУРЫ И ГРАДОСТРОИТЕЛЬСТВА АДМИНИСТРАЦИИ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ СОВЕТСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ ОРДЖОНИКИДЗЕВСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ ОКТЯБРЬСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ ЛЕНИНСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ КИРОВСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ КАЛИНИНСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН',
                'АДМИНИСТРАЦИЯ ДЕМСКОГО РАЙОНА ГОРОДСКОГО ОКРУГА ГОРОД УФА РЕСПУБЛИКИ БАШКОРТОСТАН'
            ]

            if participant.CustomerLegalName not in commission:
                continue

            participants.append(participant)

        return participants

    def send_file(self, file_path):

        participants = self.parse_file(file_path)

        participants_data = []
        if participants:
            for participant in participants:
                data = {
                    'Number': participant.Number,
                    'Subject': participant.Subject,
                    'PublicationDate': participant.PublicationDate,
                    'CustomerLegalName': participant.CustomerLegalName,
                    'ParticipantName': participant.ParticipantName,
                    'ParticipantTIN': participant.ParticipantTIN,
                    'ParticipantTRRC': participant.ParticipantTRRC
                }

                participants_data.append(data)

        payload = {
            "participants": participants_data
        }
        print(payload)
        return self.hc.post_batch(constants.DIRECTUM_POST_PARTICIPANT, payload, wrap_key='participants')
