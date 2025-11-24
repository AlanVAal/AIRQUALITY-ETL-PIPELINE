import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings('ignore')

# Configuración
CSV_PATH = '../data/raw/air_quality.csv'

def load_data():
    """Carga y prepara los datos"""
    print("📊 Cargando datos...")
    df = pd.read_csv(CSV_PATH)
    
    # Convertir datetime
    df['datetime'] = pd.to_datetime(df['datetime'])
    
    # Calcular AQI simplificado para PM2.5
    def calculate_aqi_pm25(pm25):
        if pd.isna(pm25):
            return None
        if pm25 <= 12.0:
            return (50 / 12.0) * pm25
        elif pm25 <= 35.4:
            return 50 + ((100 - 50) / (35.4 - 12.1)) * (pm25 - 12.1)
        elif pm25 <= 55.4:
            return 100 + ((150 - 100) / (55.4 - 35.5)) * (pm25 - 35.5)
        elif pm25 <= 150.4:
            return 150 + ((200 - 150) / (150.4 - 55.5)) * (pm25 - 55.5)
        else:
            return 200 + ((300 - 200) / (250.4 - 150.5)) * (pm25 - 150.5)
    
    df['aqi'] = df['PM2.5'].apply(calculate_aqi_pm25)
    
    print(f"✓ Datos cargados: {len(df):,} registros")
    print(f"✓ Estaciones: {df['station_name'].nunique()}")
    print(f"✓ Rango de fechas: {df['datetime'].min()} a {df['datetime'].max()}")
    
    return df

def create_kpis(df):
    """Crea KPIs principales"""
    
    # Calcular últimos valores disponibles por estación
    latest_data = df.sort_values('datetime').groupby('station_id').last()
    
    kpis = {
        'pm25_avg': latest_data['PM2.5'].mean(),
        'pm10_avg': latest_data['PM10'].mean(),
        'o3_avg': latest_data['O3'].mean(),
        'aqi_avg': latest_data['aqi'].mean(),
        'total_stations': df['station_id'].nunique(),
        'latest_date': df['datetime'].max()
    }
    
    print("\n" + "="*60)
    print("📊 INDICADORES CLAVE DE CALIDAD DEL AIRE")
    print("="*60)
    print(f"\n🌡️  PM2.5 Promedio Actual: {kpis['pm25_avg']:.2f} µg/m³")
    print(f"🌫️  PM10 Promedio Actual: {kpis['pm10_avg']:.2f} µg/m³")
    print(f"☁️  O3 Promedio Actual: {kpis['o3_avg']:.4f} ppm")
    print(f"📈 AQI Promedio: {kpis['aqi_avg']:.1f}")
    print(f"📍 Estaciones Activas: {kpis['total_stations']}")
    print(f"📅 Última actualización: {kpis['latest_date']}")
    print("="*60 + "\n")
    
    return kpis

def create_station_map(df):
    """Mapa de estaciones con niveles actuales"""
    
    # Obtener último registro de cada estación
    latest = df.sort_values('datetime').groupby('station_id').last().reset_index()
    
    # Filtrar estaciones con coordenadas válidas
    latest = latest.dropna(subset=['lat', 'lon', 'PM2.5'])
    
    # Categorizar por nivel de contaminación
    def categorize_pm25(pm25):
        if pm25 <= 12:
            return 'Buena'
        elif pm25 <= 35.4:
            return 'Moderada'
        elif pm25 <= 55.4:
            return 'No Saludable para Grupos Sensibles'
        elif pm25 <= 150.4:
            return 'No Saludable'
        else:
            return 'Muy No Saludable'
    
    latest['categoria'] = latest['PM2.5'].apply(categorize_pm25)
    
    # Colores por categoría
    color_map = {
        'Buena': '#22c55e',
        'Moderada': '#eab308',
        'No Saludable para Grupos Sensibles': '#f97316',
        'No Saludable': '#ef4444',
        'Muy No Saludable': '#991b1b'
    }
    
    latest['color'] = latest['categoria'].map(color_map)
    
    # Crear mapa
    fig = go.Figure()
    
    for categoria in ['Buena', 'Moderada', 'No Saludable para Grupos Sensibles', 'No Saludable', 'Muy No Saludable']:
        data = latest[latest['categoria'] == categoria]
        
        if len(data) > 0:
            fig.add_trace(go.Scattermapbox(
                lat=data['lat'],
                lon=data['lon'],
                mode='markers',
                marker=dict(
                    size=15,
                    color=color_map[categoria],
                    opacity=0.8
                ),
                text=data['station_name'],
                customdata=data[['PM2.5', 'PM10', 'O3', 'datetime']],
                hovertemplate='<b>%{text}</b><br>' +
                             'PM2.5: %{customdata[0]:.2f} µg/m³<br>' +
                             'PM10: %{customdata[1]:.2f} µg/m³<br>' +
                             'O3: %{customdata[2]:.4f} ppm<br>' +
                             'Fecha: %{customdata[3]}<br>' +
                             '<extra></extra>',
                name=categoria
            ))
    
    # Centro del mapa (México)
    fig.update_layout(
        mapbox=dict(
            style='open-street-map',
            center=dict(lat=23.6345, lon=-102.5528),  # Centro de México
            zoom=4.5
        ),
        title='🗺️ Mapa de Estaciones de Monitoreo - Niveles Actuales de PM2.5',
        height=600,
        showlegend=True,
        legend=dict(
            yanchor="top",
            y=0.99,
            xanchor="left",
            x=0.01,
            bgcolor="rgba(255, 255, 255, 0.8)"
        )
    )
    
    return fig

def create_kpi_cards(kpis):
    """Crea tarjetas de KPIs principales"""
    
    fig = make_subplots(
        rows=1, cols=3,
        subplot_titles=('PM2.5 Promedio', 'PM10 Promedio', 'O3 Promedio'),
        specs=[[{'type': 'indicator'}, {'type': 'indicator'}, {'type': 'indicator'}]]
    )
    
    # PM2.5
    fig.add_trace(
        go.Indicator(
            mode="number+delta",
            value=kpis['pm25_avg'],
            title={'text': "PM2.5<br><span style='font-size:0.8em'>µg/m³</span>"},
            delta={'reference': 12, 'relative': False},
            domain={'x': [0, 1], 'y': [0, 1]},
            number={'suffix': " µg/m³", 'font': {'size': 40}}
        ),
        row=1, col=1
    )
    
    # PM10
    fig.add_trace(
        go.Indicator(
            mode="number+delta",
            value=kpis['pm10_avg'],
            title={'text': "PM10<br><span style='font-size:0.8em'>µg/m³</span>"},
            delta={'reference': 54, 'relative': False},
            domain={'x': [0, 1], 'y': [0, 1]},
            number={'suffix': " µg/m³", 'font': {'size': 40}}
        ),
        row=1, col=2
    )
    
    # O3
    fig.add_trace(
        go.Indicator(
            mode="number+delta",
            value=kpis['o3_avg'],
            title={'text': "O3<br><span style='font-size:0.8em'>ppm</span>"},
            delta={'reference': 0.070, 'relative': False},
            domain={'x': [0, 1], 'y': [0, 1]},
            number={'suffix': " ppm", 'font': {'size': 40}, 'valueformat': '.4f'}
        ),
        row=1, col=3
    )
    
    fig.update_layout(
        title='📊 Indicadores Principales de Calidad del Aire',
        height=300,
        showlegend=False
    )
    
    return fig

def create_timeline(df):
    """Timeline de contaminantes últimos 30 días"""
    
    # Filtrar últimos 30 días
    max_date = df['datetime'].max()
    min_date = max_date - timedelta(days=30)
    df_recent = df[df['datetime'] >= min_date].copy()
    
    # Agrupar por día
    daily = df_recent.groupby(df_recent['datetime'].dt.date).agg({
        'PM2.5': 'mean',
        'PM10': 'mean',
        'O3': 'mean'
    }).reset_index()
    
    daily.columns = ['date', 'PM2.5', 'PM10', 'O3']
    
    # Crear subplot con 3 gráficos
    fig = make_subplots(
        rows=3, cols=1,
        subplot_titles=('PM2.5 (µg/m³)', 'PM10 (µg/m³)', 'O3 (ppm)'),
        vertical_spacing=0.1
    )
    
    # PM2.5
    fig.add_trace(
        go.Scatter(
            x=daily['date'],
            y=daily['PM2.5'],
            mode='lines+markers',
            name='PM2.5',
            line=dict(color='#ef4444', width=2),
            marker=dict(size=6),
            fill='tozeroy',
            fillcolor='rgba(239, 68, 68, 0.1)'
        ),
        row=1, col=1
    )
    
    # Línea de referencia PM2.5
    fig.add_hline(y=12, line_dash="dash", line_color="green", 
                  annotation_text="Límite Bueno", row=1, col=1)
    
    # PM10
    fig.add_trace(
        go.Scatter(
            x=daily['date'],
            y=daily['PM10'],
            mode='lines+markers',
            name='PM10',
            line=dict(color='#f97316', width=2),
            marker=dict(size=6),
            fill='tozeroy',
            fillcolor='rgba(249, 115, 22, 0.1)'
        ),
        row=2, col=1
    )
    
    # Línea de referencia PM10
    fig.add_hline(y=54, line_dash="dash", line_color="green", 
                  annotation_text="Límite Bueno", row=2, col=1)
    
    # O3
    fig.add_trace(
        go.Scatter(
            x=daily['date'],
            y=daily['O3'],
            mode='lines+markers',
            name='O3',
            line=dict(color='#3b82f6', width=2),
            marker=dict(size=6),
            fill='tozeroy',
            fillcolor='rgba(59, 130, 246, 0.1)'
        ),
        row=3, col=1
    )
    
    # Línea de referencia O3
    fig.add_hline(y=0.070, line_dash="dash", line_color="green", 
                  annotation_text="Límite Bueno", row=3, col=1)
    
    fig.update_xaxes(title_text="Fecha", row=3, col=1)
    fig.update_yaxes(title_text="µg/m³", row=1, col=1)
    fig.update_yaxes(title_text="µg/m³", row=2, col=1)
    fig.update_yaxes(title_text="ppm", row=3, col=1)
    
    fig.update_layout(
        title='📈 Evolución de Contaminantes - Últimos 30 Días',
        height=800,
        showlegend=False,
        hovermode='x unified'
    )
    
    return fig

def create_top_stations(df):
    """Top 5 estaciones con mayor contaminación"""
    
    # Calcular promedio de PM2.5 por estación
    station_avg = df.groupby(['station_id', 'station_name']).agg({
        'PM2.5': 'mean',
        'PM10': 'mean',
        'O3': 'mean'
    }).reset_index()
    
    # Ordenar por PM2.5 y tomar top 5
    top5 = station_avg.nlargest(5, 'PM2.5')
    
    # Crear gráfico de barras horizontales
    fig = go.Figure()
    
    fig.add_trace(go.Bar(
        y=top5['station_name'],
        x=top5['PM2.5'],
        orientation='h',
        marker=dict(
            color=top5['PM2.5'],
            colorscale='Reds',
            showscale=True,
            colorbar=dict(title="PM2.5<br>µg/m³")
        ),
        text=[f"{v:.2f} µg/m³" for v in top5['PM2.5']],
        textposition='auto',
        hovertemplate='<b>%{y}</b><br>' +
                     'PM2.5: %{x:.2f} µg/m³<br>' +
                     '<extra></extra>'
    ))
    
    # Líneas de referencia
    fig.add_vline(x=12, line_dash="dash", line_color="green", 
                  annotation_text="Bueno", annotation_position="top")
    fig.add_vline(x=35.4, line_dash="dash", line_color="orange", 
                  annotation_text="Moderado", annotation_position="top")
    fig.add_vline(x=55.4, line_dash="dash", line_color="red", 
                  annotation_text="No Saludable", annotation_position="top")
    
    fig.update_layout(
        title='🏆 Top 5 Estaciones con Mayor Contaminación (PM2.5 Promedio)',
        xaxis_title='PM2.5 Promedio (µg/m³)',
        yaxis_title='',
        height=400,
        template='plotly_white'
    )
    
    return fig

def generate_complete_dashboard():
    """Genera dashboard completo en un solo HTML"""
    
    print("\n🚀 Generando Dashboard Completo de Calidad del Aire")
    print("="*60)
    
    # Cargar datos
    df = load_data()
    
    # Calcular KPIs
    kpis = create_kpis(df)
    
    # Crear visualizaciones
    print("\n📊 Generando visualizaciones...")
    
    print("  1/4 Mapa de estaciones...")
    fig_map = create_station_map(df)
    
    print("  2/4 KPIs principales...")
    fig_kpis = create_kpi_cards(kpis)
    
    print("  3/4 Timeline de contaminantes...")
    fig_timeline = create_timeline(df)
    
    print("  4/4 Top 5 estaciones...")
    fig_top = create_top_stations(df)
    
    # Crear HTML combinado
    print("\n📝 Creando archivo HTML...")
    
    html_content = f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>Dashboard de Calidad del Aire - México</title>
    <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
    <style>
        body {{
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            margin: 0;
            padding: 20px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
        }}
        .container {{
            max-width: 1400px;
            margin: 0 auto;
            background: white;
            border-radius: 20px;
            padding: 40px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.3);
        }}
        h1 {{
            text-align: center;
            color: #1f2937;
            font-size: 2.5em;
            margin-bottom: 10px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
        }}
        .subtitle {{
            text-align: center;
            color: #6b7280;
            font-size: 1.2em;
            margin-bottom: 40px;
        }}
        .chart {{
            margin-bottom: 40px;
            background: #f9fafb;
            padding: 20px;
            border-radius: 15px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.05);
        }}
        .footer {{
            text-align: center;
            color: #6b7280;
            margin-top: 40px;
            padding-top: 20px;
            border-top: 2px solid #e5e7eb;
        }}
        .stats {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }}
        .stat-card {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            padding: 20px;
            border-radius: 15px;
            color: white;
            text-align: center;
        }}
        .stat-value {{
            font-size: 2em;
            font-weight: bold;
            margin: 10px 0;
        }}
        .stat-label {{
            font-size: 0.9em;
            opacity: 0.9;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>🌍 Dashboard de Calidad del Aire</h1>
        <div class="subtitle">
            Monitoreo de Estaciones Ambientales en México<br>
            <small>Última actualización: {kpis['latest_date'].strftime('%d/%m/%Y %H:%M')}</small>
        </div>
        
        <div class="stats">
            <div class="stat-card">
                <div class="stat-label">📍 Estaciones Activas</div>
                <div class="stat-value">{kpis['total_stations']}</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">🌡️ PM2.5 Promedio</div>
                <div class="stat-value">{kpis['pm25_avg']:.1f}</div>
                <div class="stat-label">µg/m³</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">🌫️ PM10 Promedio</div>
                <div class="stat-value">{kpis['pm10_avg']:.1f}</div>
                <div class="stat-label">µg/m³</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">📈 AQI Promedio</div>
                <div class="stat-value">{kpis['aqi_avg']:.0f}</div>
            </div>
        </div>
        
        <div class="chart" id="map"></div>
        <div class="chart" id="kpis"></div>
        <div class="chart" id="timeline"></div>
        <div class="chart" id="top"></div>
        
        <div class="footer">
            <p><strong>Dashboard de Calidad del Aire - Proyecto ETL con Apache Airflow</strong></p>
            <p>Datos de estaciones de monitoreo ambiental en México</p>
            <p style="font-size: 0.9em; color: #9ca3af;">
                Los datos mostrados son promedios calculados de las estaciones de monitoreo.<br>
                Límites basados en estándares de la EPA (Environmental Protection Agency)
            </p>
        </div>
    </div>
    
    <script>
        // Configuración común para todos los gráficos
        var config = {{responsive: true, displayModeBar: true}};
        
        // Renderizar gráficos
        {fig_map.to_html(div_id='map', include_plotlyjs=False, config=dict(responsive=True))}
        {fig_kpis.to_html(div_id='kpis', include_plotlyjs=False, config=dict(responsive=True))}
        {fig_timeline.to_html(div_id='timeline', include_plotlyjs=False, config=dict(responsive=True))}
        {fig_top.to_html(div_id='top', include_plotlyjs=False, config=dict(responsive=True))}
    </script>
</body>
</html>
"""
    
    # Guardar HTML
    output_file = 'dashboard_calidad_aire.html'
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write(html_content)
    
    print(f"\n✅ Dashboard generado exitosamente: {output_file}")
    print("\n" + "="*60)
    print("📋 Visualizaciones incluidas:")
    print("  ✓ Mapa interactivo de estaciones con niveles actuales")
    print("  ✓ KPIs principales (PM2.5, PM10, O3)")
    print("  ✓ Timeline de contaminantes últimos 30 días")
    print("  ✓ Top 5 estaciones con mayor contaminación")
    print("\n💡 Abre el archivo en tu navegador para visualizar el dashboard")
    print("="*60 + "\n")

if __name__ == '__main__':
    generate_complete_dashboard()