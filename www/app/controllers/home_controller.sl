# Home controller - handles the root routes

class HomeController extends Controller
    # GET /
    def index(req)
        return render("home/index", {
            "title": "SoliKV — Multi-core Redis-protocol key-value store in Rust",
            "layout": "layouts/home"
        });
    end

    # GET /health
    def health(req)
        return {
            "status": 200,
            "headers": {"Content-Type": "application/json"},
            "body": "{\"status\":\"ok\"}"
        };
    end
end
