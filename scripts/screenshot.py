"""Take README screenshots of a running dashboard (needs playwright + Chrome).

    python3 scripts/screenshot.py http://localhost:8080 docs/img
"""
import asyncio
import sys

from playwright.async_api import async_playwright


async def main(base, out):
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        pg = await (await b.new_context(viewport={"width": 1440, "height": 900}, device_scale_factor=1)).new_page()
        await pg.goto(base, wait_until="domcontentloaded")
        await pg.wait_for_timeout(3000)
        await pg.screenshot(path=f"{out}/dashboard.png")
        # Open the most affected house from the live feed.
        await pg.click("#feed li[data-house]:not([data-house=''])")
        await pg.wait_for_timeout(2500)
        await pg.evaluate("document.querySelector('#house-panel').scrollIntoView({block: 'end'})")
        await pg.wait_for_timeout(800)
        await pg.screenshot(path=f"{out}/house.png")
        await pg.click("nav button[data-tab=pipeline]")
        await pg.wait_for_timeout(2500)
        await pg.screenshot(path=f"{out}/pipeline.png")
        await pg.click("nav button[data-tab=csr]")
        await pg.wait_for_timeout(2500)
        await pg.screenshot(path=f"{out}/csr.png")
        await b.close()


asyncio.run(main(sys.argv[1], sys.argv[2]))
