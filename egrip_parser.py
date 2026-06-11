import xml.etree.ElementTree as ET
import zipfile
import os
from datetime import datetime
import gc
from pymongo import MongoClient
import threading
from concurrent.futures import ThreadPoolExecutor
import glob
import time


class EGRIPAdvancedParser:
    def __init__(self, db_client, batch_size=500):
        self.db = db_client
        self.batch_size = batch_size
        self.count_add = 0
        self.count_del = 0
        # Общие переменные для всего архива
        self.iplist = []
        self.ip_ids = []

    def truncate_field(self, value, max_length=500):
        """Ограничение длины строковых полей чтобы избежать ошибок индексации"""
        if value and len(str(value)) > max_length:
            return str(value)[:max_length] + "..."
        return value

    def bulk_insert_ip(self):
        """Пакетная вставка накопленных ИП с обработкой ошибок"""
        if len(self.iplist) > 0:
            try:

                # Сначала удаляем существующие записи
                delete_result = self.db.delete_many({'ОГРНИП': {'$in': self.ip_ids}})
                self.count_del += delete_result.deleted_count

                # Затем вставляем новые
                insert_result = self.db.insert_many(self.iplist)

                self.iplist.clear()
                self.ip_ids.clear()
                gc.collect()

                print(f"Батч ИП успешно вставлен, удалено записей: {delete_result.deleted_count}")

            except Exception as e:
                print(f"Ошибка bulk insert ИП: {e}")
                # Fallback: индивидуальная обработка с ограничением полей
                self.bulk_insert_ip_safe()

    def bulk_insert_ip_safe(self):
        """Безопасная вставка ИП с ограничением длинных полей"""
        if not self.iplist:
            return

        successful_inserts = 0
        failed_docs = []

        print(f"Безопасная вставка {len(self.iplist)} записей ИП...")

        for doc in self.iplist:
            try:
                # Ограничиваем длинные поля перед вставкой
                safe_doc = self.make_doc_safe(doc)

                # Удаляем старую запись
                self.db.delete_one({'ОГРНИП': safe_doc['ОГРНИП']})
                # Вставляем новую
                self.db.insert_one(safe_doc)
                successful_inserts += 1

            except Exception as e:
                print(f"Не удалось вставить документ ИП ОГРНИП {doc.get('ОГРНИП')}: {e}")
                failed_docs.append(doc)

        print(f"Успешно вставлено ИП: {successful_inserts}, не удалось: {len(failed_docs)}")

        # Сохраняем неудачные документы для отладки
        if failed_docs:
            self.save_failed_docs(failed_docs)

        self.iplist.clear()
        self.ip_ids.clear()
        gc.collect()

    def make_doc_safe(self, doc):
        """Создает безопасную версию документа ИП с ограниченными полями"""
        safe_doc = doc.copy()

        # Ограничиваем длинные строковые поля
        if 'ФИО' in safe_doc and isinstance(safe_doc['ФИО'], dict):
            for field in ['Фамилия', 'Имя', 'Отчество']:
                if field in safe_doc['ФИО']:
                    safe_doc['ФИО'][field] = self.truncate_field(safe_doc['ФИО'][field], 100)

        if 'СвАдрМЖ' in safe_doc and isinstance(safe_doc['СвАдрМЖ'], dict):
            if 'АдресРФ' in safe_doc['СвАдрМЖ'] and isinstance(safe_doc['СвАдрМЖ']['АдресРФ'], dict):
                if 'НаселПункт' in safe_doc['СвАдрМЖ']['АдресРФ'] and isinstance(
                        safe_doc['СвАдрМЖ']['АдресРФ']['НаселПункт'], dict):
                    if 'НаимНаселПункт' in safe_doc['СвАдрМЖ']['АдресРФ']['НаселПункт']:
                        safe_doc['СвАдрМЖ']['АдресРФ']['НаселПункт']['НаимНаселПункт'] = self.truncate_field(
                            safe_doc['СвАдрМЖ']['АдресРФ']['НаселПункт']['НаимНаселПункт'], 100
                        )

        # Ограничиваем другие потенциально длинные поля
        for field in ['Email', 'НаимВидИП']:
            if field in safe_doc:
                safe_doc[field] = self.truncate_field(safe_doc[field], 100)

        return safe_doc

    def save_failed_docs(self, failed_docs):
        """Сохраняет неудачные документы в файл для отладки"""
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"failed_docs_ip_{timestamp}.txt"

            with open(filename, 'w', encoding='utf-8') as f:
                for doc in failed_docs:
                    f.write(f"ОГРНИП: {doc.get('ОГРНИП')}\n")
                    fio = doc.get('ФИО', {})
                    f.write(f"ФИО: {fio.get('Фамилия', '')} {fio.get('Имя', '')} {fio.get('Отчество', '')}\n")
                    f.write(f"Ошибка: Слишком длинные поля для индексации\n")
                    f.write("-" * 50 + "\n")

            print(f"Неудачные документы ИП сохранены в {filename}")
        except Exception as e:
            print(f"Не удалось сохранить неудачные документы ИП: {e}")

    def process_element_ip(self, elem):
        """Обработка элемента ИП - УПРОЩЕННАЯ ВЕРСИЯ"""
        if elem.tag == "СвИП":
            self.count_add += 1

            ip_data = self.parse_sv_ip_element(elem)
            if ip_data and ip_data.get('ОГРНИП'):
                # Сразу создаем безопасную версию документа
                safe_ip_data = self.make_doc_safe(ip_data)
                self.iplist.append(safe_ip_data)
                self.ip_ids.append(safe_ip_data['ОГРНИП'])

            # Вставляем батч при достижении лимита
            if len(self.iplist) >= self.batch_size:
                self.bulk_insert_ip()

    def parse_sv_ip_element(self, elem):
        """Парсинг элемента СвИП - УПРОЩЕННАЯ ВЕРСИЯ БЕЗ ОКВЭД"""
        try:
            ip_data = {
                'source': 'EGRIP',
                'parsed_at': datetime.now()
            }

            # ОСНОВНЫЕ АТРИБУТЫ
            attrs = elem.attrib
            ip_data['ОГРНИП'] = attrs.get('ОГРНИП')
            ip_data['ИННФЛ'] = attrs.get('ИННФЛ')
            ip_data['ДатаОГРНИП'] = attrs.get('ДатаОГРНИП')
            ip_data['КодВидИП'] = attrs.get('КодВидИП')
            ip_data['НаимВидИП'] = attrs.get('НаимВидИП')

            # ФИО И ЛИЧНЫЕ ДАННЫЕ
            ip_data.update(self.parse_fio_data(elem))

            # АДРЕС МЕСТА ЖИТЕЛЬСТВА
            sv_adres = elem.find('СвАдрМЖ')
            if sv_adres is not None:
                ip_data['СвАдрМЖ'] = self.parse_address_ip(sv_adres)

            # РЕГИСТРИРУЮЩИЙ ОРГАН
            sv_reg_org = elem.find('СвРегОрг')
            if sv_reg_org is not None:
                ip_data['РегОрган'] = {
                    'КодНО': sv_reg_org.get('КодНО'),
                    'НаимНО': sv_reg_org.get('НаимНО'),
                    'АдрРО': sv_reg_org.get('АдрРО')
                }

            # ЭЛЕКТРОННАЯ ПОЧТА
            sv_email = elem.find('СвАдрЭлПочты')
            if sv_email is not None:
                ip_data['Email'] = sv_email.get('E-mail')

            # РЕГИСТРАЦИЯ В ПФР
            sv_reg_pf = elem.find('СвРегПФ')
            if sv_reg_pf is not None:
                ip_data['РегПФ'] = {
                    'РегНомПФ': sv_reg_pf.get('РегНомПФ'),
                    'ДатаРег': sv_reg_pf.get('ДатаРег')
                }
                sv_org_pf = sv_reg_pf.find('СвОргПФ')
                if sv_org_pf is not None:
                    ip_data['РегПФ']['ОрганПФ'] = {
                        'КодПФ': sv_org_pf.get('КодПФ'),
                        'НаимПФ': sv_org_pf.get('НаимПФ')
                    }

            # УЧЕТ В НАЛОГОВОМ ОРГАНЕ
            sv_uchet_no = elem.find('СвУчетНО')
            if sv_uchet_no is not None:
                ip_data['УчетНО'] = {
                    'ИННФЛ': sv_uchet_no.get('ИННФЛ'),
                    'ДатаПостУч': sv_uchet_no.get('ДатаПостУч')
                }
                sv_no = sv_uchet_no.find('СвНО')
                if sv_no is not None:
                    ip_data['УчетНО']['НО'] = {
                        'КодНО': sv_no.get('КодНО'),
                        'НаимНО': sv_no.get('НаимНО')
                    }

            # ЗАПИСИ ЕГРИП
            ip_data['ЗаписиЕГРИП'] = self.parse_zapisi_egrip(elem)

            return ip_data

        except Exception as e:
            print(f"EGRIP: Ошибка парсинга СвИП: {e}")
            import traceback
            traceback.print_exc()
            return None

    def parse_fio_data(self, elem):
        """Парсинг ФИО и личных данных"""
        fio_data = {}

        # Данные ФЛ
        sv_fl = elem.find('СвФЛ')
        if sv_fl is not None:
            # Пол
            fio_data['Пол'] = 'Мужской' if sv_fl.get('Пол') == '1' else 'Женский'

            # ФИО
            fio_rus = sv_fl.find('ФИОРус')
            if fio_rus is not None:
                fio_data['ФИО'] = {
                    'Фамилия': fio_rus.get('Фамилия'),
                    'Имя': fio_rus.get('Имя'),
                    'Отчество': fio_rus.get('Отчество')
                }

        # Гражданство
        sv_grazhd = elem.find('СвГражд')
        if sv_grazhd is not None:
            fio_data['Гражданство'] = {
                'ВидГражд': sv_grazhd.get('ВидГражд')
            }

        return fio_data

    def parse_address_ip(self, sv_adres):
        """Парсинг адреса места жительства ИП"""
        address_data = {}

        address_rf = sv_adres.find('АдресРФ')
        if address_rf is not None:
            address_data['Индекс'] = address_rf.get('Индекс')
            address_data['КодРегион'] = address_rf.get('КодРегион')
            address_data['КодАдрКладр'] = address_rf.get('КодАдрКладр')
            address_data['Дом'] = address_rf.get('Дом')
            address_data['Корпус'] = address_rf.get('Корпус')
            address_data['Кварт'] = address_rf.get('Кварт')

            region = address_rf.find('Регион')
            if region is not None:
                address_data['Регион'] = region.get('НаимРегион')

            nasel_punkt = address_rf.find('НаселПункт')
            if nasel_punkt is not None:
                address_data['НаселПункт'] = {
                    'ТипНаселПункт': nasel_punkt.get('ТипНаселПункт'),
                    'НаимНаселПункт': nasel_punkt.get('НаимНаселПункт')
                }

            street = address_rf.find('Улица')
            if street is not None:
                address_data['Улица'] = {
                    'ТипУлица': street.get('ТипУлица'),
                    'НаимУлица': street.get('НаимУлица')
                }

        return address_data

    def parse_zapisi_egrip(self, elem):
        """Парсинг записей ЕГРИП"""
        zapisi = []

        for zapis in elem.findall('.//СвЗапЕГРИП'):
            zapis_data = {
                'ИдЗап': zapis.get('ИдЗап'),
                'ГРНИП': zapis.get('ГРНИП'),
                'ДатаЗап': zapis.get('ДатаЗап')
            }

            # Вид записи
            vid_zap = zapis.find('ВидЗап')
            if vid_zap is not None:
                zapis_data['ВидЗаписи'] = {
                    'КодСПВЗ': vid_zap.get('КодСПВЗ'),
                    'НаимВидЗап': vid_zap.get('НаимВидЗап')
                }

            # Регистрирующий орган
            sv_reg_org = zapis.find('СвРегОрг')
            if sv_reg_org is not None:
                zapis_data['РегОрган'] = {
                    'КодНО': sv_reg_org.get('КодНО'),
                    'НаимНО': sv_reg_org.get('НаимНО')
                }

            zapisi.append(zapis_data)

        return zapisi

    def parse_xml_file(self, xml_file, xml_filename):
        """Парсинг одного XML файла"""
        try:
            xml_content = xml_file.read()

            # Определяем кодировку
            for encoding in ['utf-8', 'windows-1251']:
                try:
                    xml_content_decoded = xml_content.decode(encoding)
                    break
                except UnicodeDecodeError:
                    continue
            else:
                print(f"EGRIP: Не удалось декодировать XML файл: {xml_filename}")
                return

            # Парсим XML и ищем ВСЕ элементы СвИП
            root = ET.fromstring(xml_content_decoded)

            # Ищем все элементы СвИП в любом месте документа
            all_sv_ip = root.findall('.//СвИП')
            print(f"{xml_filename}: Найдено ИП: {len(all_sv_ip)}")

            # Обрабатываем каждый найденный СвИП
            for sv_ip in all_sv_ip:
                self.process_element_ip(sv_ip)

            print(f"{xml_filename}: Обработка завершена")

        except Exception as e:
            print(f"EGRIP: Ошибка обработки XML файла {xml_filename}: {e}")
            import traceback
            traceback.print_exc()

    def process_single_zip_file(self, zip_path):
        """Обработка одного ZIP файла со множеством XML"""
        print(f"EGRIP: Начинаем обработку архива: {os.path.basename(zip_path)}")

        if not os.path.exists(zip_path):
            print(f"EGRIP: Файл не найден: {zip_path}")
            return 0

        archive_start_time = time.time()

        try:
            with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                # Получаем ВСЕ файлы в архиве
                all_files = zip_ref.namelist()
                print(f"Всего файлов в архиве: {len(all_files)}")

                # Ищем XML файлы
                xml_files = [f for f in all_files if f.lower().endswith('.xml')]

                print(f"Найдено XML файлов: {len(xml_files)}")

                if not xml_files:
                    print("Детальный список файлов в архиве:")
                    for i, file in enumerate(all_files[:50]):
                        print(f"   {i + 1}: {file}")
                    return 0

                for i, xml_file in enumerate(xml_files, 1):
                    print(f"Обрабатываем XML ({i}/{len(xml_files)}): {xml_file}")
                    with zip_ref.open(xml_file) as file:
                        self.parse_xml_file(file, xml_file)

                # Вставляем оставшиеся данные после обработки всех XML
                if self.iplist:
                    print(f"Вставляем финальный батч из {len(self.iplist)} записей...")
                    self.bulk_insert_ip()

            archive_time = time.time() - archive_start_time
            print(f"Архив {os.path.basename(zip_path)} обработан за {archive_time:.2f} сек")
            print(f"Итого из архива: {self.count_add} ИП")

            return self.count_add

        except Exception as e:
            print(f"EGRIP: Ошибка при обработке архива {zip_path}: {e}")
            import traceback
            traceback.print_exc()
            return 0

    def parse_all_zip_archives(self, directory_path):
        """Обработка ВСЕХ ZIP архивов в указанной директории"""
        print(f"EGRIP: Запускаем обработку ВСЕХ архивов в директории: {directory_path}")

        if not os.path.exists(directory_path):
            print(f"Директория не найдена: {directory_path}")
            return

        # Ищем все ZIP файлы в директории
        zip_files = glob.glob(os.path.join(directory_path, "*.zip"))
        print(f"Найдено ZIP архивов: {len(zip_files)}")

        if not zip_files:
            print("ZIP архивы не найдены")
            return

        total_start_time = time.time()
        total_processed = 0
        successful_archives = 0

        print(f"\n СПИСОК АРХИВОВ ДЛЯ ОБРАБОТКИ:")
        for i, zip_file in enumerate(zip_files, 1):
            print(f"   {i}. {os.path.basename(zip_file)}")

        print(f"\n НАЧИНАЕМ ОБРАБОТКУ {len(zip_files)} АРХИВОВ...")

        for i, zip_file in enumerate(zip_files, 1):
            print(f"\n{'=' * 60}")
            print(f"АРХИВ {i}/{len(zip_files)}: {os.path.basename(zip_file)}")
            print(f"{'=' * 60}")

            try:
                archive_count = self.process_single_zip_file(zip_file)
                if archive_count > 0:
                    total_processed += archive_count
                    successful_archives += 1
                    print(f"УСПЕШНО: {archive_count} записей")
                else:
                    print(f"ПРЕДУПРЕЖДЕНИЕ: Архив не содержал данных или произошла ошибка")

            except Exception as e:
                print(f"ОШИБКА при обработке архива {zip_file}: {e}")
                continue

        total_time = time.time() - total_start_time

        print(f"\n{'=' * 80}")
        print(f"ОБРАБОТКА ЕГРИП ЗАВЕРШЕНА!")
        print(f"{'=' * 80}")
        print(f"ИТОГОВАЯ СТАТИСТИКА ЕГРИП:")
        print(f"Успешно обработано архивов: {successful_archives}/{len(zip_files)}")
        print(f"Всего обработано ИП: {total_processed}")
        print(f"Обновлено записей: {self.count_del}")
        print(f"Общее время обработки: {total_time:.2f} сек")
        print(f"Средняя скорость: {total_processed / total_time:.1f} записей/сек")
        print(f"{'=' * 80}")

        return total_processed

    def parse_single_zip_archive(self, zip_path):
        """Обработка одного ZIP архива (для обратной совместимости)"""
        return self.process_single_zip_file(zip_path)
