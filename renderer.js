const { ipcRenderer } = require('electron');

// Update berat dari serial
ipcRenderer.on('update-berat', (event, berat) => {
    document.getElementById('berat').textContent = berat;
});

// Update overlay data dari WebSocket
ipcRenderer.on('update-overlay', (event, data) => {
    document.getElementById('plat_nomor').textContent = data.plat_nomor;
    document.getElementById('jbi').textContent = data.jbi;
    document.getElementById('berat_lebih').textContent = data.berat_lebih;
    document.getElementById('persentase').textContent = data.persentase;
    document.getElementById('tilang').textContent = data.tilang;
});