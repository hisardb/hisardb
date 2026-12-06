from pathlib import Path
from shutil import copytree

root = Path(__file__).resolve().parents[1]
source = root / '.agents' / 'skills'
target = root / '.claude' / 'skills'
for skill in sorted(source.iterdir()):
    if skill.is_dir() and (skill / 'SKILL.md').is_file():
        copytree(skill, target / skill.name, dirs_exist_ok=True)
        print(f'Synced {skill.name}')
