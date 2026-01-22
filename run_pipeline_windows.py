import os
import subprocess
import sys

# Konfiguracja
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
SCRIPT_PATH = os.path.join(BASE_DIR, "scripts", "spark_processing.py")


def main():
    print(">>> START LOCAL PIPELINE (WINDOWS MODE) <<<")

    # 1. Tworzenie folderów
    if not os.path.exists(RAW_DIR):
        os.makedirs(RAW_DIR)
        print(f"Utworzono folder: {RAW_DIR}")

    # 2. Sprawdzenie/Pobranie CSV
    csv_path = os.path.join(RAW_DIR, "vehicles.csv")
    if not os.path.exists(csv_path):
        print("Nie znaleziono vehicles.csv. Próbuję pobrać z Kaggle...")
        try:
            subprocess.check_call(
                f'kaggle datasets download -d austinreese/craigslist-carstrucks-data -p "{RAW_DIR}" --unzip --force',
                shell=True)
        except:
            print("!!! BŁĄD POBIERANIA !!!")
            print("Pobierz plik ręcznie z Kaggle, nazwij go 'vehicles.csv' i wrzuć do folderu data/raw/")
            sys.exit(1)
    else:
        print("Plik vehicles.csv już istnieje. Pomijam pobieranie.")

    # 3. Uruchomienie Sparka
    print(">>> Uruchamiam skrypt Spark...")
    subprocess.check_call([sys.executable, SCRIPT_PATH])

    print("\n>>> PIPELINE ZAKOŃCZONY. Sprawdź folder data/processed/ <<<")


if __name__ == "__main__":
    main()