import os

services = {
    'api_gateway': 'api_gateway',
    'auth_service': 'auth_service',
    'catalog_service': 'catalog_service',
    'order_service': 'order_service',
    'payment_service': 'payment_service',
    'notification_service': 'notification_service',
    'analytics_service': 'analytics_service',
}

for folder, service_name in services.items():
    main_file = os.path.join(folder, 'main.py')
    if not os.path.exists(main_file):
        print(f"Skipping {main_file} - not found")
        continue
    
    with open(main_file, 'r', encoding='utf-8') as f:
        content = f.read()
    
    # Add Resource import
    if 'from opentelemetry.sdk.resources import Resource' not in content:
        content = content.replace(
            'from opentelemetry.sdk.trace import TracerProvider',
            'from opentelemetry.sdk.trace import TracerProvider\nfrom opentelemetry.sdk.resources import Resource'
        )
    
    # Replace TracerProvider() with Resource.create
    old = 'provider = TracerProvider()'
    new = f'resource = Resource.create({{"service.name": "{service_name}"}})\nprovider = TracerProvider(resource=resource)'
    content = content.replace(old, new)
    
    with open(main_file, 'w', encoding='utf-8') as f:
        f.write(content)
    
    print(f"Fixed {main_file}")

print("Done!")