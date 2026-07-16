from playwright.sync_api import sync_playwright
import os
import glob

def run_cuj(page):
    page.goto("http://localhost:8501")
    page.wait_for_timeout(2000)

    # Click to navigate to UFDR Upload tab
    page.get_by_text("UFDR Upload").first.click(force=True)
    page.wait_for_timeout(1000)

    # Upload dummy file to trigger the metadata form
    page.locator("input[type='file']").set_input_files("dummy_file.ufdr")
    page.wait_for_timeout(3000)

    # Fill out the form completely to enable the button
    page.locator("input[aria-label='Case Name *']").fill("Test Case")
    page.wait_for_timeout(500)

    page.locator("input[aria-label='Examiner Name *']").fill("Test Examiner")
    # Press Enter to ensure Streamlit registers the input
    page.locator("input[aria-label='Examiner Name *']").press("Enter")
    page.wait_for_timeout(1500)

    page.screenshot(path="/home/jules/verification/screenshots/filled_form.png")

    # Hover over enabled button
    try:
        page.get_by_role("button", name="Upload and Process").hover()
        page.wait_for_timeout(1000)
        page.screenshot(path="/home/jules/verification/screenshots/enabled_button_hover.png")
    except Exception as e:
        print(f"Could not hover on button: {e}")

    page.wait_for_timeout(1000)

if __name__ == "__main__":
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(
            record_video_dir="/home/jules/verification/videos"
        )
        page = context.new_page()
        try:
            run_cuj(page)
        finally:
            context.close()  # MUST close context to save the video
            browser.close()

        videos = glob.glob("/home/jules/verification/videos/*.webm")
        if videos:
            print(f"Video saved to: {videos[0]}")
