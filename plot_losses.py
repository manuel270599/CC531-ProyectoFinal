import csv, matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

data = {}
with open('/home/hadoop/cc531-covid/outputs/training_losses.csv') as f:
    for row in csv.DictReader(f):
        m = row['modelo']
        data.setdefault(m, {'x': [], 'y': []})
        data[m]['x'].append(int(row['iteracion']))
        data[m]['y'].append(float(row['loss'].replace(',', '.')))

# Tomar solo la corrida del cluster (primeros puntos de cada modelo)
limits = {'MLP': 20, 'SVR': 20, 'RandomForest': 5, 'KNN': 5}
configs = [
    ('MLP', 'mlp_loss.png', 'Curva de Pérdida - Multilayer Perceptron (MLP)', 'Época', 'Loss (MSE Regularizado)'),
    ('SVR', 'svr_loss.png', 'Curva de Pérdida - Support Vector Regression (SVR)', 'Iteración', 'Loss (Huber)'),
    ('RandomForest', 'rf_loss.png', 'Convergencia de Error - Random Forest (RF)', 'Número de Árboles', 'RMSE Validación'),
    ('KNN', 'knn_loss.png', 'Curva de Error - KNN Distribuido', 'Vecinos (K)', 'RMSE Validación')
]

for key, fname, title, xlabel, ylabel in configs:
    if key in data:
        lim = limits[key]
        plt.figure(figsize=(7, 4.2))
        plt.plot(data[key]['x'][:lim], data[key]['y'][:lim], marker='o', linewidth=2, color='#1f77b4')
        plt.title(title, fontsize=12, fontweight='bold')
        plt.xlabel(xlabel, fontsize=10)
        plt.ylabel(ylabel, fontsize=10)
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.tight_layout()
        plt.savefig(f'/home/hadoop/cc531-covid/outputs/{fname}', dpi=150)
        plt.close()
        print("OK ->", fname)
