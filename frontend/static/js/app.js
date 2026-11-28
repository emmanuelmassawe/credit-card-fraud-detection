// ==================== CONFIG ====================
const API_URL =
  window.location.port === "5500"
    ? "http://localhost:8000"
    : window.location.origin;

// ==================== PCA GRID ====================
const pcaGrid = document.getElementById("pcaGrid");
for (let i = 1; i <= 28; i++) {
  const inp = document.createElement("input");
  inp.type = "number";
  inp.id = `v${i}`;
  inp.placeholder = `V${i}`;
  inp.step = "any";
  inp.required = true;
  pcaGrid.appendChild(inp);
}

// ==================== NAVIGATION ====================
document.getElementById("hamburger").addEventListener("click", () => {
  document.getElementById("mainNav").classList.toggle("open");
});

const navLinks = document.querySelectorAll(".nav-link");
window.addEventListener("scroll", () => {
  const sections = ["home", "detect", "about"];
  let current = "home";
  sections.forEach((id) => {
    const el = document.getElementById(id);
    if (el && window.scrollY >= el.offsetTop - 120) {
      current = id;
    }
  });
  navLinks.forEach((a) => {
    a.classList.toggle("active", a.getAttribute("href") === `#${current}`);
  });
});

// ==================== SAMPLE DATA ====================
const SAMPLE_TRANSACTIONS = {
  normal: {
    Time: 0.0,
    Amount: 149.62,
    V1: -1.3598071336738,
    V2: -0.0727811733098497,
    V3: 2.53634673796914,
    V4: 1.37815522427443,
    V5: -0.338320769942518,
    V6: 0.462387777762292,
    V7: 0.239598554061257,
    V8: 0.0986979012610507,
    V9: 0.363786969611213,
    V10: 0.0907941719789316,
    V11: -0.551599533260813,
    V12: -0.617800855762348,
    V13: -0.991389847235408,
    V14: -0.311169353699879,
    V15: 1.46817697209427,
    V16: -0.470400525259478,
    V17: 0.207971241929242,
    V18: 0.0257905801985591,
    V19: 0.403992960255733,
    V20: 0.251412098239705,
    V21: -0.018306777944153,
    V22: 0.277837575558899,
    V23: -0.110473910188767,
    V24: 0.0669280749146731,
    V25: 0.128539358273528,
    V26: -0.189114843888824,
    V27: 0.133558376740387,
    V28: -0.0210530534538215,
  },
  fraud: {
    Time: 406.0,
    Amount: 0.0,
    V1: -2.3122265423263,
    V2: 1.95199201064158,
    V3: -1.60985073229769,
    V4: 3.9979055875468,
    V5: -0.522187864667764,
    V6: -1.42654531920595,
    V7: -2.53738730624579,
    V8: 1.39165724829804,
    V9: -2.77008927719433,
    V10: -2.77227214465915,
    V11: 3.20203320709635,
    V12: -2.89990738849473,
    V13: -0.595221881324605,
    V14: -4.28925378244217,
    V15: 0.389724120274487,
    V16: -1.14074717980657,
    V17: -2.83005567450437,
    V18: -0.0168224681808257,
    V19: 0.416955705037907,
    V20: 0.126910559061474,
    V21: 0.517232370861764,
    V22: -0.0350493686052974,
    V23: -0.465211076182388,
    V24: 0.320198198514526,
    V25: 0.0445191674731724,
    V26: 0.177839798284401,
    V27: 0.261145002567677,
    V28: -0.143275874698919,
  },
};

function fillForm(tx) {
  document.getElementById("time").value = tx.Time;
  document.getElementById("amount").value = tx.Amount;
  for (let i = 1; i <= 28; i++) {
    document.getElementById(`v${i}`).value = tx[`V${i}`];
  }
}

function loadNormalTransaction() {
  fillForm(SAMPLE_TRANSACTIONS.normal);
  showToast("Legitimate transaction sample loaded", "success");
}

function loadFraudTransaction() {
  fillForm(SAMPLE_TRANSACTIONS.fraud);
  showToast("Fraudulent transaction sample loaded", "danger");
}

function loadRandomTransaction() {
  const tx = {
    Time: Math.floor(Math.random() * 172800),
    Amount: parseFloat((Math.random() * 2000).toFixed(2)),
  };
  for (let i = 1; i <= 28; i++) {
    tx[`V${i}`] = parseFloat((Math.random() * 6 - 3).toFixed(6));
  }
  fillForm(tx);
  showToast("Random transaction generated", "info");
}

document
  .getElementById("btnNormalSample")
  .addEventListener("click", loadNormalTransaction);
document
  .getElementById("btnFraudSample")
  .addEventListener("click", loadFraudTransaction);
document
  .getElementById("btnRandomSample")
  .addEventListener("click", loadRandomTransaction);

// ==================== TOAST ====================
function showToast(message, type = "info") {
  const toast = document.createElement("div");
  toast.className = "toast";
  const colors = {
    success: "linear-gradient(135deg, #10b981, #059669)",
    danger: "linear-gradient(135deg, #ef4444, #dc2626)",
    info: "linear-gradient(135deg, #00a388, #0284c7)",
  };
  toast.style.background = colors[type] || colors.info;
  toast.textContent = message;
  document.body.appendChild(toast);

  setTimeout(() => {
    toast.style.opacity = "0";
    setTimeout(() => toast.remove(), 300);
  }, 2500);
}

// ==================== FORM SUBMIT ====================
document
  .getElementById("predictionForm")
  .addEventListener("submit", async (e) => {
    e.preventDefault();
    const btn = document.getElementById("submitBtn");
    btn.disabled = true;
    btn.innerHTML = `<div class="spinner"></div> Analyzing…`;

    const payload = {
      Time: parseFloat(document.getElementById("time").value),
      Amount: parseFloat(document.getElementById("amount").value),
    };
    for (let i = 1; i <= 28; i++) {
      payload[`V${i}`] = parseFloat(document.getElementById(`v${i}`).value);
    }

    try {
      const res = await fetch(`${API_URL}/predict`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      if (!res.ok) {
        let errorMsg = `Request failed (${res.status})`;
        try {
          const errBody = await res.json();
          if (errBody.detail) {
            errorMsg =
              typeof errBody.detail === "string"
                ? errBody.detail
                : JSON.stringify(errBody.detail);
          }
        } catch (_) {
          // ignore JSON parse failure
        }
        throw new Error(errorMsg);
      }

      const result = await res.json();
      showResults(result, payload);
    } catch (err) {
      showError(err.message || "Unable to reach prediction service.");
      showToast(`Error: ${err.message}`, "danger");
    } finally {
      btn.disabled = false;
      btn.innerHTML = `<i class="fas fa-search"></i> Analyze Transaction`;
    }
  });

function showError(message) {
  document.getElementById("emptyState").style.display = "none";
  const card = document.getElementById("resultsCard");
  card.style.display = "block";
  const container = document.getElementById("resultContent");
  container.innerHTML = `
    <div class="error-banner">
      <i class="fas fa-circle-exclamation"></i>
      <strong>Analysis Failed</strong>
      <p id="errorText"></p>
    </div>
  `;
  document.getElementById("errorText").textContent = message;
}

function showResults(result, payload) {
  const isFraud = result.prediction === 1;
  const prob = Number(result.fraud_probability ?? 0);
  const fraudPct = (prob * 100).toFixed(2);
  const confPct = Number(result.confidence ?? 0).toFixed(2);

  document.getElementById("emptyState").style.display = "none";
  const card = document.getElementById("resultsCard");
  card.style.display = "block";

  document.getElementById("resultContent").innerHTML = `
    <div class="verdict ${isFraud ? "danger" : "safe"}">
      <span class="verdict-icon">
        <i class="fas fa-${isFraud ? "exclamation-triangle" : "check-circle"}"></i>
      </span>
      <h2>${isFraud ? "Fraud Detected" : "Legitimate"}</h2>
      <p>${
        isFraud
          ? "This transaction shows strong indicators of fraudulent activity."
          : "This transaction appears to be legitimate with high confidence."
      }</p>
    </div>

    <div class="result-metrics">
      <div class="metric">
        <span class="metric-label">Prediction</span>
        <span class="metric-value" style="color:${isFraud ? "var(--danger)" : "var(--safe)"}">
          ${result.prediction_label} (${result.prediction})
        </span>
      </div>
      <div class="metric">
        <span class="metric-label">Fraud Probability</span>
        <span class="metric-value">${fraudPct}%</span>
      </div>
      <div class="metric">
        <span class="metric-label">Model Confidence</span>
        <span class="metric-value">${confPct}%</span>
      </div>
      <div class="metric">
        <span class="metric-label">Amount</span>
        <span class="metric-value">$${Number(payload.Amount).toFixed(2)}</span>
      </div>
    </div>

    <div class="confidence-bar">
      <div class="bar-label">
        <span>Fraud Risk</span>
        <span>${fraudPct}%</span>
      </div>
      <div class="bar-track">
        <div class="bar-fill ${isFraud ? "danger-fill" : "safe-fill"}"
             style="width:0%"
             id="barFill"></div>
      </div>
    </div>
  `;

  card.scrollIntoView({ behavior: "smooth", block: "nearest" });

  requestAnimationFrame(() => {
    setTimeout(() => {
      const fill = document.getElementById("barFill");
      if (fill) {
        fill.style.width = `${Math.min(Math.max(parseFloat(fraudPct), 0), 100)}%`;
      }
    }, 100);
  });

  showToast(
    isFraud ? "⚠️ Fraud Detected!" : "✅ Legitimate Transaction",
    isFraud ? "danger" : "success",
  );
}
