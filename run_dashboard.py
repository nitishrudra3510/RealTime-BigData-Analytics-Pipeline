#!/usr/bin/env python3
"""
Web Dashboard Server for Real-Time Big Data Analytics Pipeline
Starts a local web server to display the dashboard
"""

import http.server
import socketserver
import webbrowser
import os
import sys
from pathlib import Path

def start_dashboard_server(port=8000):
    """Start the dashboard web server"""
    try:
        # Change to the project directory
        project_dir = Path(__file__).parent
        os.chdir(project_dir)
        
        # Create a simple HTTP server
        handler = http.server.SimpleHTTPRequestHandler
        
        with socketserver.TCPServer(("", port), handler) as httpd:
            print("🚀 Starting Real-Time Big Data Analytics Dashboard Server")
            print("=" * 60)
            print(f"📊 Dashboard URL: http://localhost:{port}")
            print(f"📁 Serving files from: {project_dir}")
            print("=" * 60)
            print("\n📋 Available Dashboards:")
            print(f"   🌐 Basic Dashboard: http://localhost:{port}/web_dashboard.html")
            print(f"   📈 Advanced Dashboard: http://localhost:{port}/advanced_dashboard.html")
            print("\n🔍 Other Files:")
            print(f"   📊 Results: http://localhost:{port}/results/")
            print(f"   📋 Reports: http://localhost:{port}/reports/")
            print(f"   📓 Notebooks: http://localhost:{port}/notebooks/")
            print("\n" + "=" * 60)
            print("🎉 Dashboard server is running!")
            print("📱 Open your browser and navigate to the URLs above")
            print("⏹️  Press Ctrl+C to stop the server")
            print("=" * 60)
            
            # Try to open the dashboard automatically
            try:
                webbrowser.open(f'http://localhost:{port}/web_dashboard.html')
                print("\n🌐 Opening dashboard in your default browser...")
            except Exception as e:
                print(f"\n⚠️  Could not open browser automatically: {e}")
                print("   Please manually open: http://localhost:8000/web_dashboard.html")
            
            # Start the server
            httpd.serve_forever()
            
    except KeyboardInterrupt:
        print("\n\n⏹️  Dashboard server stopped by user")
        print("👋 Thank you for using the Real-Time Big Data Analytics Pipeline!")
    except OSError as e:
        if e.errno == 48:  # Address already in use
            print(f"\n❌ Port {port} is already in use. Trying port {port + 1}...")
            start_dashboard_server(port + 1)
        else:
            print(f"\n❌ Error starting server: {e}")
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")

def main():
    """Main function"""
    print("🚀 Real-Time Big Data Analytics Pipeline - Web Dashboard")
    print("=" * 60)
    
    # Check if dashboard files exist
    dashboard_files = ['web_dashboard.html', 'advanced_dashboard.html']
    missing_files = [f for f in dashboard_files if not os.path.exists(f)]
    
    if missing_files:
        print(f"❌ Missing dashboard files: {', '.join(missing_files)}")
        print("   Please ensure the dashboard files are created first.")
        return
    
    print("✅ Dashboard files found")
    print("🌐 Starting web server...")
    
    # Start the server
    start_dashboard_server()

if __name__ == "__main__":
    main()
