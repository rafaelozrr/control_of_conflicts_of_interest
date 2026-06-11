import xml.etree.ElementTree as ET
import zipfile
import os
from datetime import datetime
import gc
from pymongo import MongoClient
# import threading
# from concurrent.futures import ThreadPoolExecutor
import glob
import time


class EGRULAdvancedParser:
    def __init__(self, db_client, batch_size=500):
        self.db = db_client
        self.batch_size = batch_size
        self.count_add = 0
        self.count_del = 0


        self.ulist = []
        self.ul_ids = []

    def truncate_field(self, value, max_length=500):
        """Ограничение длины строковых полей чтобы избежать ошибок индексации"""
        if value and len(str(value)) > max_length:
            return str(value)[:max_length] + "..."
        return value

    def bulk_insert_ul(self):
        """Пакетная вставка накопленных юрлиц с обработкой ошибок"""
        if len(self.ulist) > 0:
            try:

                # Сначала удаляем существующие записи
                delete_result = self.db.delete_many({'ОГРН': {'$in': self.ul_ids}})
                self.count_del += delete_result.deleted_count

                # Затем вставляем новые
                insert_result = self.db.insert_many(self.ulist)

                self.ulist.clear()
                self.ul_ids.clear()
                gc.collect()


            except Exception as e:
                print(f"Ошибка bulk insert: {e}")
                # Fallback: индивидуальная обработка с ограничением полей
                self.bulk_insert_ul_safe()

    def bulk_insert_ul_safe(self):
        """Безопасная вставка с ограничением длинных полей"""
        if not self.ulist:
            return

        successful_inserts = 0
        failed_docs = []

        for doc in self.ulist:
            try:
                # Ограничиваем длинные поля перед вставкой
                safe_doc = self.make_doc_safe(doc)

                # Удаляем старую запись
                self.db.delete_one({'ОГРН': safe_doc['ОГРН']})
                # Вставляем новую
                self.db.insert_one(safe_doc)
                successful_inserts += 1

            except Exception as e:
                print(f"Не удалось вставить документ ОГРН {doc.get('ОГРН')}: {e}")
                failed_docs.append(doc)

        print(f"Успешно вставлено: {successful_inserts}, не удалось: {len(failed_docs)}")

        # Сохраняем неудачные документы для отладки
        if failed_docs:
            self.save_failed_docs(failed_docs)

        self.ulist.clear()
        self.ul_ids.clear()
        gc.collect()

    def make_doc_safe(self, doc):
        """Создает безопасную версию документа с ограниченными полями"""
        safe_doc = doc.copy()

        # Ограничиваем длинные строковые поля
        if 'НаимЮЛПолн' in safe_doc:
            safe_doc['НаимЮЛПолн'] = self.truncate_field(safe_doc['НаимЮЛПолн'], 500)

        if 'НаимСокр' in safe_doc:
            safe_doc['НаимСокр'] = self.truncate_field(safe_doc['НаимСокр'], 200)

        if 'Адрес' in safe_doc and isinstance(safe_doc['Адрес'], dict):
            if 'Улица' in safe_doc['Адрес'] and isinstance(safe_doc['Адрес']['Улица'], dict):
                if 'НаимУлица' in safe_doc['Адрес']['Улица']:
                    safe_doc['Адрес']['Улица']['НаимУлица'] = self.truncate_field(
                        safe_doc['Адрес']['Улица']['НаимУлица'], 100
                    )

        # Ограничиваем другие потенциально длинные поля
        for field in ['Email', 'НаимВидКап']:
            if field in safe_doc:
                safe_doc[field] = self.truncate_field(safe_doc[field], 100)

        return safe_doc

    def save_failed_docs(self, failed_docs):
        """Сохраняет неудачные документы в файл для отладки"""
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"failed_docs_{timestamp}.txt"

            with open(filename, 'w', encoding='utf-8') as f:
                for doc in failed_docs:
                    f.write(f"ОГРН: {doc.get('ОГРН')}\n")
                    f.write(f"Наименование: {doc.get('НаимЮЛПолн', '')[:100]}...\n")
                    f.write(f"Ошибка: Слишком длинные поля для индексации\n")
                    f.write("-" * 50 + "\n")

            print(f"Неудачные документы сохранены в {filename}")
        except Exception as e:
            print(f"Не удалось сохранить неудачные документы: {e}")

    def process_element_ul(self, elem):
        """Обработка элемента юрлица - ПОЛНАЯ ВЕРСИЯ"""
        if elem.tag == "СвЮЛ":
            self.count_add += 1

            ul_data = self.parse_sv_ul_element(elem)
            if ul_data and ul_data.get('ОГРН'):
                # Сразу создаем безопасную версию документа
                safe_ul_data = self.make_doc_safe(ul_data)
                self.ulist.append(safe_ul_data)
                self.ul_ids.append(safe_ul_data['ОГРН'])

            # Вставляем батч при достижении лимита
            if len(self.ulist) >= self.batch_size:
                self.bulk_insert_ul()

    def parse_sv_ul_element(self, elem):
        """Парсинг элемента СвЮЛ - ПОЛНАЯ ВЕРСИЯ"""
        try:
            ul_data = {
                'source': 'EGRUL',
                'parsed_at': datetime.now()
            }

            # ОСНОВНЫЕ АТРИБУТЫ
            attrs = elem.attrib
            ul_data['ОГРН'] = attrs.get('ОГРН')
            ul_data['ИНН'] = attrs.get('ИНН')
            ul_data['КПП'] = attrs.get('КПП')
            ul_data['ДатаОГРН'] = attrs.get('ДатаОГРН')
            ul_data['СпрОПФ'] = attrs.get('СпрОПФ')
            ul_data['КодОПФ'] = attrs.get('КодОПФ')
            ul_data['ПолнНаимОПФ'] = attrs.get('ПолнНаимОПФ')

            # НАИМЕНОВАНИЕ
            sv_naim = elem.find('СвНаимЮЛ')
            if sv_naim is not None:
                ul_data['НаимЮЛПолн'] = sv_naim.get('НаимЮЛПолн')
                sokrat_naim = sv_naim.find('СвНаимЮЛСокр')
                if sokrat_naim is not None:
                    ul_data['НаимСокр'] = sokrat_naim.get('НаимСокр')

            # АДРЕС
            sv_adres = elem.find('СвАдресЮЛ')
            if sv_adres is not None:
                ul_data['Адрес'] = self.parse_address(sv_adres)

            # СТАТУС
            sv_status = elem.find('СвСтатус')
            if sv_status is not None:
                ul_data['Статус'] = self.parse_status(sv_status)

            # ОКВЭД
            sv_okved = elem.find('СвОКВЭД')
            if sv_okved is not None:
                ul_data['ОКВЭД'] = self.parse_okved(sv_okved)

            # ДОЛЖНОСТНЫЕ ЛИЦА - ВАЖНО!
            ul_data['ДолжностныеЛица'] = self.parse_dolzhn_fl(elem)

            # УЧРЕДИТЕЛИ
            ul_data['Учредители'] = self.parse_uchrediteli(elem)

            # УСТАВНЫЙ КАПИТАЛ
            sv_ust_kap = elem.find('СвУстКап')
            if sv_ust_kap is not None:
                ul_data['УставныйКапитал'] = {
                    'НаимВидКап': sv_ust_kap.get('НаимВидКап'),
                    'СумКап': sv_ust_kap.get('СумКап')
                }

            # РЕГИСТРИРУЮЩИЙ ОРГАН
            sv_reg_org = elem.find('СвРегОрг')
            if sv_reg_org is not None:
                ul_data['РегОрган'] = {
                    'КодНО': sv_reg_org.get('КодНО'),
                    'НаимНО': sv_reg_org.get('НаимНО'),
                    'АдрРО': sv_reg_org.get('АдрРО')
                }

            # ЭЛЕКТРОННАЯ ПОЧТА
            sv_email = elem.find('СвАдрЭлПочты')
            if sv_email is not None:
                ul_data['Email'] = sv_email.get('E-mail')

            # ЗАПИСИ ЕГРЮЛ
            ul_data['ЗаписиЕГРЮЛ'] = self.parse_zapisi_egrul(elem)

            return ul_data

        except Exception as e:
            print(f"EGRUL: Ошибка парсинга СвЮЛ: {e}")
            import traceback
            traceback.print_exc()
            return None

    def parse_address(self, sv_adres):
        """Парсинг адреса"""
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

            street = address_rf.find('Улица')
            if street is not None:
                address_data['Улица'] = {
                    'ТипУлица': street.get('ТипУлица'),
                    'НаимУлица': street.get('НаимУлица')
                }

        return address_data

    def parse_status(self, sv_status):
        """Парсинг статуса"""
        status_data = {}

        status = sv_status.find('СвСтатус')
        if status is not None:
            status_data['КодСтатусЮЛ'] = status.get('КодСтатусЮЛ')
            status_data['НаимСтатусЮЛ'] = status.get('НаимСтатусЮЛ')

        # Решение об исключении
        reshenie = sv_status.find('СвРешИсклЮЛ')
        if reshenie is not None:
            status_data['РешениеИсключение'] = {
                'ДатаРеш': reshenie.get('ДатаРеш'),
                'НомерРеш': reshenie.get('НомерРеш'),
                'ДатаПубликации': reshenie.get('ДатаПубликации'),
                'НомерЖурнала': reshenie.get('НомерЖурнала')
            }

        return status_data

    def parse_okved(self, sv_okved):
        """Парсинг ОКВЭД"""
        okveds = []

        # Основной ОКВЭД
        osn_okved = sv_okved.find('СвОКВЭДОсн')
        if osn_okved is not None:
            okveds.append({
                'КодОКВЭД': osn_okved.get('КодОКВЭД'),
                'НаимОКВЭД': osn_okved.get('НаимОКВЭД'),
                'ПрВерсОКВЭД': osn_okved.get('ПрВерсОКВЭД'),
                'Основной': True
            })

        # Дополнительные ОКВЭД
        for dop_okved in sv_okved.findall('СвОКВЭДДоп'):
            okveds.append({
                'КодОКВЭД': dop_okved.get('КодОКВЭД'),
                'НаимОКВЭД': dop_okved.get('НаимОКВЭД'),
                'ПрВерсОКВЭД': dop_okved.get('ПрВерсОКВЭД'),
                'Основной': False
            })

        return okveds

    def parse_dolzhn_fl(self, elem):
        """Парсинг должностных лиц - ВАЖНАЯ ФУНКЦИЯ!"""
        dolzhnosti = []

        # Ищем все элементы с должностными лицами
        for dolzhn_fl in elem.findall('.//СведДолжнФЛ'):
            dolzhnost_data = {}

            # Данные ФЛ
            sv_fl = dolzhn_fl.find('СвФЛ')
            if sv_fl is not None:
                dolzhnost_data['ФИО'] = {
                    'Фамилия': sv_fl.get('Фамилия'),
                    'Имя': sv_fl.get('Имя'),
                    'Отчество': sv_fl.get('Отчество')
                }
                dolzhnost_data['ИННФЛ'] = sv_fl.get('ИННФЛ')

            # Данные должности
            sv_dolzhn = dolzhn_fl.find('СвДолжн')
            if sv_dolzhn is not None:
                dolzhnost_data['Должность'] = {
                    'ВидДолжн': sv_dolzhn.get('ВидДолжн'),
                    'НаимВидДолжн': sv_dolzhn.get('НаимВидДолжн'),
                    'НаимДолжн': sv_dolzhn.get('НаимДолжн')
                }

            # Пол
            sv_pol = dolzhn_fl.find('СвПолФЛ')
            if sv_pol is not None:
                dolzhnost_data['Пол'] = 'Мужской' if sv_pol.get('Пол') == '1' else 'Женский'

            # Гражданство
            sv_grazhd = dolzhn_fl.find('СвГраждФЛ')
            if sv_grazhd is not None:
                dolzhnost_data['Гражданство'] = {
                    'КодГражд': sv_grazhd.get('КодГражд')
                }

            if dolzhnost_data:
                dolzhnosti.append(dolzhnost_data)

        return dolzhnosti

    def parse_uchrediteli(self, elem):
        """Парсинг учредителей"""
        uchrediteli = []

        sv_uchreditel = elem.find('СвУчредит')
        if sv_uchreditel is not None:
            for uch_fl in sv_uchreditel.findall('.//УчрФЛ'):
                uchreditel_data = {}

                # Данные ФЛ
                sv_fl = uch_fl.find('СвФЛ')
                if sv_fl is not None:
                    uchreditel_data['ФИО'] = {
                        'Фамилия': sv_fl.get('Фамилия'),
                        'Имя': sv_fl.get('Имя'),
                        'Отчество': sv_fl.get('Отчество')
                    }
                    uchreditel_data['ИННФЛ'] = sv_fl.get('ИННФЛ')

                # Доля в уставном капитале
                dolya = uch_fl.find('ДоляУстКап')
                if dolya is not None:
                    uchreditel_data['Доля'] = {
                        'НоминСтоим': dolya.get('НоминСтоим')
                    }
                    razmer_doli = dolya.find('РазмерДоли')
                    if razmer_doli is not None:
                        procent = razmer_doli.find('Процент')
                        if procent is not None:
                            uchreditel_data['Доля']['Процент'] = procent.text

                if uchreditel_data:
                    uchrediteli.append(uchreditel_data)

        return uchrediteli

    def parse_zapisi_egrul(self, elem):
        """Парсинг записей ЕГРЮЛ"""
        zapisi = []

        for zapis in elem.findall('.//СвЗапЕГРЮЛ'):
            zapis_data = {
                'ИдЗап': zapis.get('ИдЗап'),
                'ГРН': zapis.get('ГРН'),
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
                print(f"EGRUL: Не удалось декодировать XML файл: {xml_filename}")
                return

            # Парсим XML и ищем ВСЕ элементы СвЮЛ
            root = ET.fromstring(xml_content_decoded)

            # Ищем все элементы СвЮЛ в любом месте документа
            all_sv_ul = root.findall('.//СвЮЛ')
            print(f"{xml_filename}: Найдено юрлиц: {len(all_sv_ul)}")

            # Обрабатываем каждый найденный СвЮЛ
            for sv_ul in all_sv_ul:
                self.process_element_ul(sv_ul)

            print(f"{xml_filename}: Обработка завершена")

        except Exception as e:
            print(f"EGRUL: Ошибка обработки XML файла {xml_filename}: {e}")
            import traceback
            traceback.print_exc()

    def process_single_zip_file(self, zip_path):
        """Обработка одного ZIP файла со множеством XML"""
        print(f"EGRUL: Начинаем обработку архива: {os.path.basename(zip_path)}")

        if not os.path.exists(zip_path):
            print(f"EGRUL: Файл не найден: {zip_path}")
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
                if self.ulist:
                    print(f"Вставляем финальный батч из {len(self.ulist)} записей...")
                    self.bulk_insert_ul()

            archive_time = time.time() - archive_start_time
            print(f"Архив {os.path.basename(zip_path)} обработан за {archive_time:.2f} сек")
            print(f"Итого из архива: {self.count_add} юрлиц")

            return self.count_add

        except Exception as e:
            print(f"EGRUL: Ошибка при обработке архива {zip_path}: {e}")
            import traceback
            traceback.print_exc()
            return 0

    def parse_all_zip_archives(self, directory_path):
        """Обработка ВСЕХ ZIP архивов в указанной директории"""
        try:
            print(f"EGRUL: Запускаем обработку ВСЕХ архивов в директории: {directory_path}")

            if not os.path.exists(directory_path):
                print(f"Директория не найдена: {directory_path}")
                return 0

            # Ищем все ZIP файлы в директории
            zip_files = glob.glob(os.path.join(directory_path, "*.zip"))
            print(f"Найдено ZIP архивов: {len(zip_files)}")

            if not zip_files:
                print("ZIP архивы не найдены")
                return 0

            total_start_time = time.time()
            total_processed = 0
            successful_archives = 0

            print(f"\nСПИСОК АРХИВОВ ДЛЯ ОБРАБОТКИ:")
            for i, zip_file in enumerate(zip_files, 1):
                print(f"{i}. {os.path.basename(zip_file)}")

            print(f"\nНАЧИНАЕМ ОБРАБОТКУ {len(zip_files)} АРХИВОВ...")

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
            print(f"ОБРАБОТКА ЗАВЕРШЕНА!")
            print(f"{'=' * 80}")
            print(f"ИТОГОВАЯ СТАТИСТИКА:")
            print(f"Успешно обработано архивов: {successful_archives}/{len(zip_files)}")
            print(f"Всего обработано юрлиц: {total_processed}")
            print(f"Обновлено записей: {self.count_del}")
            print(f"Общее время обработки: {total_time:.2f} сек")
            print(f"Средняя скорость: {total_processed / total_time:.1f} записей/сек")
            print(f"{'=' * 80}")

            return total_processed

        except Exception as e:
            print(f"КРИТИЧЕСКАЯ ОШИБКА В parse_all_zip_archives: {e}")
            import traceback
            traceback.print_exc()
            return None

    def parse_single_zip_archive(self, zip_path):
        """Обработка одного ZIP архива (для обратной совместимости)"""
        return self.process_single_zip_file(zip_path)


