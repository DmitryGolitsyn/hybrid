use hybrid::{BudgetExceeded, StepBudget};

fn main() -> Result<(), BudgetExceeded> {
    let budget = StepBudget::new(3).spend(1)?;
    println!("Remaining steps: {}", budget.remaining());
    Ok(())
}
